package smux

import "testing"

func TestWSSMuxSenderTurn(t *testing.T) {
	s := &Session{config: DefaultConfig()}
	const large = 32752
	var bulk int
	for _, tt := range []struct {
		version int
		packed  bool
		streams uint32
		size    int
	}{
		{1, true, 4, large},
		{2, false, 4, large},
		{2, true, 1, large},
		{2, true, 4, batchBytes},
		{2, true, 4, 64},
		{2, true, 4, 0},
	} {
		s.config.Version = tt.version
		s.config.PackSmallReceiveFrames = tt.packed
		s.fanout.Store(tt.streams)
		if s.yieldAfterBulk(tt.size, &bulk) || bulk != 0 {
			t.Fatalf("unexpected sender turn for %+v", tt)
		}
	}
	for i := 1; i <= 24; i++ {
		if s.yieldAfterBulk(large, &bulk) != (i%8 == 0) {
			t.Fatalf("wrong sender turn at bulk frame %d", i)
		}
		if s.yieldAfterBulk(64, &bulk) || bulk != i%8 {
			t.Fatalf("short write changed bulk counter at frame %d", i)
		}
	}
}
