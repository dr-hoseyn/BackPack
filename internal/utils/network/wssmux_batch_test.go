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
