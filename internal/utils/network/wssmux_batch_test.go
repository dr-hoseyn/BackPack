package network

import (
	"io"
	"net"
	"testing"

	"github.com/xtaci/smux"
)

type wsBatchSink struct {
	short bool
	calls int
}

func (s *wsBatchSink) WriteBuffers(parts [][]byte) (int, error) {
	s.calls++
	n := muxVectorBytes(parts)
	if s.short {
		n--
	}
	return n, nil
}

func TestWSMuxBatchProgress(t *testing.T) {
	for _, short := range []bool{false, true} {
		var p MuxWriteProgress
		sink := &wsBatchSink{short: short}
		c := &muxVectorSocket{muxSocket: &muxSocket{progress: &p}, writer: sink}
		var counts [4]int
		for i := range counts {
			defer p.Watch(uint32(i), func() { counts[i]++ })()
		}
		_, err := c.WriteFrameBatch([][]byte{
			announcementHeader(2, 2, 3, 1), []byte("abc"),
			announcementHeader(2, 4, 8, 2), make([]byte, 8),
			announcementHeader(2, 2, 1, 3), []byte("d"),
		})
		if sink.calls != 1 || c.failed != short {
			t.Fatal(sink.calls, c.failed)
		}
		if short {
			if err != io.ErrShortWrite || counts != [4]int{} {
				t.Fatal(counts, err)
			}
		} else if err != nil || counts != [4]int{0, 1, 0, 1} {
			t.Fatal(counts, err)
		}
	}
}

func TestWSMuxBatchNegotiation(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	for _, tc := range []struct {
		flag          string
		conn, carrier net.Conn
		version       int
		enabled       bool
	}{
		{"1", &webSocketStream{}, a, 2, true},
		{"", &webSocketStream{}, a, 2, false},
		{"1", &webSocketStream{}, nil, 2, false},
		{"1", a, a, 2, false},
		{"1", &webSocketStream{}, a, 1, false},
	} {
		t.Setenv("BP_WSSMUX_BATCH", tc.flag)
		cfg := smux.DefaultConfig()
		cfg.Version = tc.version
		start := func(_ io.ReadWriteCloser, c *smux.Config) (*smux.Session, error) {
			if c.BatchWrites != tc.enabled {
				t.Fatalf("%+v: batch=%v", tc, c.BatchWrites)
			}
			return nil, io.EOF
		}
		if _, err := NewWatchedWSMuxSession(tc.conn, tc.carrier, cfg, start, nil); err != io.EOF || cfg.BatchWrites {
			t.Fatal(err, cfg)
		}
	}
}

func TestWSSMuxQueuedFramesRespectPendingOpen(t *testing.T) {
	t.Setenv("BP_WSSMUX_BATCH", "")
	server, _, _ := announcementPair(t, true, true)
	ws := WSMuxAnnouncementStream(server)
	cfg := WSMuxSessionConfig(2, MuxSettings{}, true)
	start := func(w io.ReadWriteCloser, _ *smux.Config) (*smux.Session, error) {
		wire := w.(*muxVectorSocket)
		limit := wire.QueuedFrameLimit()
		if limit != tlsRecordPlaintextSize-8 {
			t.Fatalf("unexpected frame budget %d", limit)
		}
		send := func(cmd byte, id uint32, body string) {
			t.Helper()
			if _, err := wire.WriteBuffers([][]byte{announcementHeader(2, cmd, len(body), id), []byte(body)}); err != nil {
				t.Fatal(err)
			}
		}
		send(smuxSYN, 3, "")
		send(2, 5, "sibling")
		if wire.QueuedFrameLimit() != 0 {
			t.Fatal("sibling traffic released a pending open")
		}
		send(smuxFIN, 3, "")
		if wire.QueuedFrameLimit() != limit {
			t.Fatal("cancellation did not restore batching")
		}
		return nil, io.EOF
	}
	if _, err := NewWatchedWSMuxSession(ws, server.NetConn(), cfg, start, nil); err != io.EOF {
		t.Fatal(err)
	}
}
