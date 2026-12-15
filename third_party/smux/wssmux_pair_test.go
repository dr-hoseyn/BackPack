package smux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type lanPairWire struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
}

func (w *lanPairWire) WriteOwnedPair(first, tail, storage []byte) (int, error) {
	close(w.entered)
	<-w.release
	body := storage[FrameHeadroom-len(first):]
	copy(body, first)
	return w.Conn.Write(body)
}

func TestWSSMuxLANPairOwnership(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	wire := &lanPairWire{a, make(chan struct{}), make(chan struct{})}
	cfg := wssMuxCreditSession().config
	cfg.KeepAliveDisabled = true
	cfg.GrowReceiveWindow = true
	cfg.MaxFrameSize = 32752
	s, err := Client(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	peer, err := Server(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if peer.pairWriter != nil {
		t.Fatal("unframed writer selected")
	}
	writer, err := s.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	reader, err := peer.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{9, 7, 5, 3}, 2*cfg.MaxFrameSize/4)
	input := bytes.Clone(want)
	done := make(chan writeResult, 1)
	go func() { n, e := writer.Write(input); done <- writeResult{n, e} }()
	released := false
	defer func() {
		if !released {
			close(wire.release)
		}
	}()
	select {
	case <-wire.entered:
	case <-time.After(4 * time.Second):
		t.Fatal("pair not written")
	}
	if err := writer.SetWriteDeadline(time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-done:
		if result.n != len(want) || !errors.Is(result.err, ErrTimeout) {
			t.Fatal(result)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("deadline did not release sender")
	}
	clear(input)
	close(wire.release)
	released = true
	if err := reader.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(reader, got); err != nil || !bytes.Equal(got, want) {
		t.Fatal("reused caller data", err)
	}
	if err := writer.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Read(got); err != io.EOF || s.writePayloads.Load() != 0 {
		t.Fatal("FIN or quota", err, s.writePayloads.Load())
	}
}

type lanShortPair int

func (w lanShortPair) WriteOwnedPair(first, tail, storage []byte) (int, error) {
	return int(w), nil
}

func TestWSSMuxLANPairPartial(t *testing.T) {
	const size = 32752
	for _, n := range []int{0, 7, 8, 9, size + 8, size + 12, size + 16, size + 17, 2*size + 15, 2*size + 16} {
		s := wssMuxCreditSession()
		s.config.MaxFrameSize = size
		s.writePayloads.Store(1)
		p := bulkPool.Get().(*[]byte)
		*p = (*p)[:FrameHeadroom+2*size]
		ch := make(chan writeResult, 1)
		r := writeRequest{payload: p, result: ch, frame: Frame{2, cmdPSH, 3, (*p)[FrameHeadroom:]}}
		err := s.writePair(lanShortPair(n), &r, make([]byte, 8), make([]byte, 8))
		result := <-ch
		want := max(0, n-8)
		if want > size {
			want = size + max(0, want-size-8)
		}
		if (err == io.ErrShortWrite) != (n < 2*size+16) || result.err != err || result.n != want || s.writePayloads.Load() != 0 || r.payload != nil {
			t.Fatal(n, result, err)
		}
	}
}
