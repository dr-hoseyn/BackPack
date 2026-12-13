package network

import (
	"github.com/xtaci/smux"
	"io"
	"testing"
)

type hybridSink struct {
	short bool
	calls int
}

func (s *hybridSink) WriteBuffers(parts [][]byte) (int, error) {
	s.calls++
	n := muxVectorBytes(parts)
	if s.short {
		n--
	}
	return n, nil
}

func TestHybridBatchProgress(t *testing.T) {
	for _, short := range []bool{false, true} {
		var p MuxWriteProgress
		sink := &hybridSink{short: short}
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

func TestHybridBatchGate(t *testing.T) {
	cfg := smux.DefaultConfig()
	for _, v := range []int{1, 2} {
		cfg.Version = v
		EnableHybridBatching(cfg, &webSocketStream{})
		if cfg.BatchWrites != (v == 2) {
			t.Fatal(v)
		}
		EnableHybridBatching(cfg, nil)
		if cfg.BatchWrites {
			t.Fatal("unframed wire")
		}
	}
}
