package network

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

func TestWSMuxReceivePressureAcrossStreams(t *testing.T) {
	const capacity = 512 << 10
	for _, tt := range []struct {
		name    string
		version int
		window  int
		stalls  bool
	}{
		{name: "v1 full carrier window", version: 1, window: capacity / 2, stalls: true},
		{name: "v2 full carrier window", version: 2, window: capacity, stalls: true},
		{name: "v2 leaves sibling headroom", version: 2, window: capacity / 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := WSMuxSessionConfig(tt.version, MuxSettings{
				MaxFrameSize: 16 << 10, MaxReceiveBuffer: capacity, MaxStreamBuffer: tt.window,
			}, true)
			cfg.KeepAliveDisabled = true
			server, client, _ := announcementPair(t, true, true)
			send, err := smux.Client(WSMuxStream(server), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { send.Close() })
			receive, err := smux.Server(WSMuxStream(client), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { receive.Close() })

			open := func() (*smux.Stream, *smux.Stream) {
				t.Helper()
				out, err := send.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				in, err := receive.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}
				return out, in
			}
			slowOut, slowIn := open()
			fastOut, fastIn := open()
			finOut, finIn := open()
			if err := slowOut.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := slowOut.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			var initial [1]byte
			if _, err := io.ReadFull(slowIn, initial[:]); err != nil {
				t.Fatal(err)
			}
			// The first read makes v2 advertise its configured window.
			// Put exactly that window into the now-idle consumer's buffer.
			filled := min(capacity, tt.window)
			if tt.version == 1 {
				filled = capacity
			}
			data := bytes.Repeat([]byte{0x42}, filled)
			if n, err := slowOut.Write(data); err != nil || n != len(data) {
				t.Fatalf("fill receive window: wrote %d of %d: %v", n, len(data), err)
			}

			if err := finOut.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if err := finIn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if n, err := finIn.Read(initial[:]); n != 0 || err != io.EOF {
				t.Fatalf("FIN with an exhausted data budget: %d bytes: %v", n, err)
			}

			const probe = 0x7f
			if err := fastOut.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := fastOut.Write([]byte{probe}); err != nil {
				t.Fatal(err)
			}
			if err := fastIn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			type reply struct {
				byte byte
				err  error
			}
			replied := make(chan reply, 1)
			go func() {
				var got [1]byte
				_, err := io.ReadFull(fastIn, got[:])
				replied <- reply{got[0], err}
			}()
			if tt.stalls {
				select {
				case result := <-replied:
					t.Fatalf("sibling did not stall behind the full receive budget: %+v", result)
				case <-time.After(100 * time.Millisecond):
				}
				// Return budget on the slow stream and verify the original
				// write reaches its sibling, with no reset or retransmission.
				drained := make([]byte, 16<<10)
				if _, err := io.ReadFull(slowIn, drained); err != nil || !bytes.Equal(drained, data[:len(drained)]) {
					t.Fatalf("could not drain slow stream: %v", err)
				}
			}
			if result := <-replied; result.err != nil || result.byte != probe {
				t.Fatalf("sibling probe: %+v", result)
			}
		})
	}
}

func TestWSSMuxKeepAliveReleasesSilentCarrierWithFullBucket(t *testing.T) {
	const capacity = 1024
	cfg := WSMuxSessionConfig(2, MuxSettings{
		MaxFrameSize: capacity, MaxReceiveBuffer: capacity, MaxStreamBuffer: capacity,
	}, true)
	cfg.KeepAliveInterval = 30 * time.Millisecond
	cfg.KeepAliveTimeout = 150 * time.Millisecond
	peerCfg := *cfg
	peerCfg.KeepAliveDisabled = true // Receive normally and stop sending after the last SYN.
	server, client, _ := announcementPair(t, true, true)
	sender, err := NewWatchedWSMuxSession(WSMuxStream(server), server.NetConn(), &peerCfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sender.Close() })
	released := make(chan struct{})
	receiver, err := NewWatchedWSMuxSession(WSMuxStream(client), client.NetConn(), cfg, smux.Server,
		func() { close(released) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { receiver.Close() })

	deadline := time.Now().Add(2 * time.Second)
	_ = receiver.SetDeadline(deadline)
	out, err := sender.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := receiver.AcceptStream(); err != nil {
		t.Fatal(err)
	}
	_ = out.SetWriteDeadline(deadline)
	if n, err := out.Write(bytes.Repeat([]byte{0x42}, capacity)); err != nil || n != capacity {
		t.Fatalf("fill receiver: wrote %d bytes: %v", n, err)
	}
	// Processing the second SYN proves the first payload filled the bucket.
	if _, err := sender.OpenStream(); err != nil {
		t.Fatal(err)
	}
	if _, err := receiver.AcceptStream(); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	select {
	case <-released:
		t.Logf("released the silent WSSMux carrier after %v", time.Since(started))
	case <-time.After(5 * cfg.KeepAliveTimeout):
		t.Fatal("silent carrier did not return its physical admission slot")
	}
	select {
	case <-sender.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("peer did not observe carrier closure")
	}
}
