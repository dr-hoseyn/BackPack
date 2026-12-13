package smux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type heldPayloadWire struct {
	net.Conn
	queued  chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *heldPayloadWire) WriteBuffers(frame [][]byte) (int, error) {
	if frame[0][1] == cmdPSH {
		w.once.Do(func() {
			close(w.queued)
			<-w.release
		})
	}
	var written int
	for _, part := range frame {
		n, err := w.Conn.Write(part)
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

func (w *heldPayloadWire) WriteFrameBatch(parts [][]byte) (int, error) {
	return w.WriteBuffers(parts)
}

func TestQueuedWritePayloadLimitPreservesControlAdmission(t *testing.T) {
	sess := &Session{
		shaper:            make(chan writeRequest, 2),
		writePayloadReady: make(chan struct{}, 1),
	}
	sess.writePayloads.Store(maxWritePayloads - 1)
	data := newFrame(2, cmdPSH, 1)
	data.data = []byte("hello")
	if _, err := queueWriteFrame[struct{}](sess, data, nil, CLSDATA, writeCancellation{}); err != nil {
		t.Fatal(err)
	}

	deadline := time.NewTimer(time.Millisecond)
	defer deadline.Stop()
	if _, err := queueWriteFrame(sess, data, deadline.C, CLSDATA, writeCancellation{}); !errors.Is(err, ErrTimeout) {
		t.Fatalf("second data frame = %v, want timeout while the only payload slot is in use", err)
	}
	control := newFrame(2, cmdNOP, 0)
	if _, err := queueWriteFrame[struct{}](sess, control, nil, CLSCTRL, writeCancellation{}); err != nil {
		t.Fatal(err)
	}
	sess.discardPendingWrites(io.ErrClosedPipe)
	if slots := sess.writePayloads.Load(); slots != maxWritePayloads-1 {
		t.Fatalf("discard left %d payload slots in use, want %d", slots, maxWritePayloads-1)
	}
}

func TestWriteDeadlineReleasesCallerPayload(t *testing.T) {
	for name, version := range map[string]int{"v1": 1, "v2": 2, "hybrid": 2} {
		t.Run(name, func(t *testing.T) {
			a, b := net.Pipe()
			t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
			wire := &heldPayloadWire{Conn: a, queued: make(chan struct{}), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(wire.release) })
			t.Cleanup(release)
			cfg := DefaultConfig()
			cfg.Version = version
			cfg.BatchWrites = name == "hybrid"
			cfg.KeepAliveDisabled = true
			client, err := Client(wire, cfg)
			if err != nil {
				t.Fatal(err)
			}
			server, err := Server(b, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { release(); _ = client.Close(); _ = server.Close() })
			sender, err := client.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			receiver, err := server.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}

			want := []byte("first write must own its payload")
			input := bytes.Clone(want)
			result := make(chan writeResult, 1)
			go func() {
				n, err := sender.Write(input)
				result <- writeResult{n: n, err: err}
			}()
			select {
			case <-wire.queued:
			case <-time.After(2 * time.Second):
				t.Fatal("carrier did not enter the payload write")
			}
			if err := sender.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-result:
				if got.n != len(want) || !errors.Is(got.err, ErrTimeout) {
					t.Fatalf("write = (%d, %v), want (%d, timeout)", got.n, got.err, len(want))
				}
			case <-time.After(2 * time.Second):
				t.Fatal("write did not return after its deadline")
			}
			clear(input)
			release()

			_ = receiver.SetReadDeadline(time.Now().Add(2 * time.Second))
			got := make([]byte, len(want))
			if _, err := io.ReadFull(receiver, got); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("peer received %q after caller reused its buffer, want %q", got, want)
			}

			// A second write with its deadline already expired cannot take
			// credit or add bytes to the carrier.
			if n, err := sender.Write(input); n != 0 || !errors.Is(err, ErrTimeout) {
				t.Fatalf("expired write = (%d, %v), want (0, timeout)", n, err)
			}
			if written := sender.numWritten.Load(); written != uint32(len(want)) {
				t.Fatalf("reserved bytes = %d, want %d", written, len(want))
			}

			tail := []byte("only fresh bytes follow the first write")
			_ = sender.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if n, err := sender.Write(tail); n != len(tail) || err != nil {
				t.Fatalf("next write = (%d, %v), want (%d, nil)", n, err, len(tail))
			}
			if err := sender.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if got, err := io.ReadAll(receiver); !bytes.Equal(got, tail) || err != nil {
				t.Fatalf("remaining bytes = (%q, %v), want (%q, nil)", got, err, tail)
			}
		})
	}
}

// Race first publication against returning credit. A missed notification
// would strand the writer when the peer has no further updates to send.
func TestHybridFirstCreditWakeup(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	sess := &Session{config: cfg, payloadSlots: make(chan struct{}, 2), shaper: make(chan writeRequest, 2), die: make(chan struct{})}
	for i := range 128 {
		st := newStream(uint32(2*i+1), 1024, sess)
		atomic.StoreUint32(&st.peerWindow, 0)
		if st.writerReady.Load() {
			t.Fatal("unexpected initial waiter")
		}
		done := make(chan error, 1)
		go func() { _, err := st.Write([]byte("x")); done <- err }()
		if i%2 == 0 {
			deadline := time.Now().Add(time.Second)
			for !st.writerReady.Load() {
				if time.Now().After(deadline) {
					t.Fatal("no credit waiter")
				}
				time.Sleep(time.Microsecond)
			}
		}
		st.update(0, 1024)
		select {
		case r := <-sess.shaper:
			sess.releaseWritePayload(r.payload, r.frame.sid)
			r.result <- writeResult{n: 1}
		case <-time.After(time.Second):
			t.Fatal("missed first credit")
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestHybridCreditDeadline(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	sess := &Session{config: cfg, payloadSlots: make(chan struct{}, 2)}
	st := newStream(1, 1024, sess)
	atomic.StoreUint32(&st.peerWindow, 0)
	if err := st.SetWriteDeadline(time.Now().Add(5 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, err := st.Write([]byte("x")); n != 0 || !errors.Is(err, ErrTimeout) {
		t.Fatal(n, err)
	}
}

func TestHybridQueueTurnLimit(t *testing.T) {
	original := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(original)
	for _, procs := range []int{2, 4, 8} {
		runtime.GOMAXPROCS(procs)
		a, b := net.Pipe()
		wire := &heldPayloadWire{Conn: a}
		cfg := DefaultConfig()
		cfg.Version = 2
		cfg.BatchWrites = true
		cfg.KeepAliveDisabled = true
		session, err := Client(wire, cfg)
		if err != nil {
			a.Close()
			b.Close()
			t.Fatal(err)
		}
		if session.payloadSlots == nil || (len(session.stripes) > 0) != (procs > 2) ||
			(procs > 2 && cap(session.shaper) != smallFrameSlots+maxWritePayloads) ||
			(procs == 2 && cap(session.shaper) != maxShaperSize) {
			t.Errorf("unexpected turn limit for %d", procs)
		}
		session.Close()
		b.Close()
	}
}
