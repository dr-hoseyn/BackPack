package network

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

func TestHybridAutoPolicy(t *testing.T) {
	t.Setenv("BP_HYBRID_AUTO_CC", "")
	t.Setenv("BP_HYBRID_AUTO", "1")
	t.Setenv("BP_HYBRID_CC", "bbr")
	t.Setenv("BP_HYBRID_DIRECT", "1")
	t.Setenv("BP_HYBRID_OWN_MEDIUM", "1")
	if hybridCongestion(true) != "cubic" || hybridCongestion(false) != TCPCongestion {
		t.Fatal("wrong dial policy")
	}
	c := smux.DefaultConfig()
	c.Version = 2
	EnableHybridBatching(c, &webSocketStream{})
	flag := c.DelayedWrites
	if flag == nil || c.DirectBatch || c.OwnMediumWrites || !c.YieldForBatch {
		t.Fatal("wrong responder policy")
	}
	EnableHybridBatching(c, &webSocketStream{announceOpen: true})
	if flag == c.DelayedWrites || c.YieldForBatch {
		t.Fatal("shared state or opener yield")
	}
	EnableHybridBatching(c, nil)
	if c.DelayedWrites != nil {
		t.Fatal("unframed")
	}
	c.Version = 1
	EnableHybridBatching(c, &webSocketStream{})
	if c.DelayedWrites != nil {
		t.Fatal("v1")
	}
	t.Setenv("BP_HYBRID_AUTO", "0")
	c.Version = 2
	EnableHybridBatching(c, &webSocketStream{})
	if c.DelayedWrites != nil || !c.DirectBatch || !c.OwnMediumWrites || hybridCongestion(true) != "bbr" {
		t.Fatal("manual configuration lost")
	}
}

func TestHybridAutoTrend(t *testing.T) {
	var flag atomic.Bool
	var s hybridSenderTrend
	for i, test := range []struct {
		ms          int
		stall, want bool
	}{
		{95, false, true}, {20, false, true}, {50, false, true}, {20, false, true}, {30, false, false},
		{80, false, false}, {0, false, false}, {80, false, false}, {95, false, true}, {1, false, true},
		{1, false, false}, {5, true, false}, {5, true, true},
	} {
		s.observe(&flag, time.Duration(test.ms)*time.Millisecond, test.stall, i == 0)
		if flag.Load() != test.want {
			t.Fatal(i)
		}
	}
}

func TestHybridAutoPool(t *testing.T) {
	t0 := time.Now()
	for _, tc := range []struct{ n, high, mbps, floor, ceiling, want int }{
		{16, 2, 6, 2, 16, 14}, {16, 1, 6, 2, 7, 7}, {16, 1, 6, 2, 16, 10}, {32, 2, 6, 2, 32, 14}, {16, 2, 6, 2, 7, 7}, {16, 0, 105, 2, 16, 2}, {16, 0, 105, 8, 16, 8},
		{4, 0, 400, 2, 16, 3}, {1, 0, 500, 2, 16, 2}, {4, 2, 5, 2, 16, 4},
	} {
		var p HybridPool
		w := HybridWindow{streams: tc.n, delayed: tc.high, measured: 2}
		for i, want := range []int{tc.floor, tc.want, tc.floor} {
			got, ok := p.Target(t0.Add([]time.Duration{0, time.Second, 6 * time.Second}[i]), w, tc.mbps, tc.floor, tc.ceiling)
			if !ok || got != want {
				t.Fatal(tc, i, got)
			}
		}
	}
	var p HybridPool
	for i, d := range []int{2, 2, 0, 2, 0, 0} {
		got, _ := p.Target(t0.Add(time.Duration(i)*time.Second), HybridWindow{streams: 16, delayed: d, measured: 2}, 6, 2, 16)
		if got != []int{2, 14, 14, 14, 14, 2}[i] {
			t.Fatal(i, got)
		}
	}
	var w HybridWindow
	for range 50000 {
		w.Add(nil, 1)
	}
	if w.probes != 16 || w.streams != 50000 {
		t.Fatal(w)
	}
	for _, sample := range []HybridWindow{w, {streams: 65, measured: 1}, {}} {
		if _, ok := p.Target(t0, sample, 20, 2, 16); ok {
			t.Fatal("missing or unsupported observations")
		}
	}
}

func TestHybridAutoCongestionScope(t *testing.T) {
	original := TCPCongestion
	t.Setenv("BP_HYBRID_AUTO", "1")
	t.Setenv("BP_HYBRID_CC", "cubic")
	for _, test := range []struct{ env, want string }{
		{"", "cubic"}, {"invalid", "cubic"}, {"bulk-bbr", "cubic"}, {"bbr", "bbr"}, {"cubic", "cubic"},
	} {
		t.Setenv("BP_HYBRID_AUTO_CC", test.env)
		if hybridClientRecords(nil).bulkBBR != (test.env == "bulk-bbr") {
			t.Errorf("unexpected deferred hint for %q", test.env)
		}
		if got := hybridCongestion(true); got != test.want {
			t.Errorf("AUTO_CC=%q: got %q want %q", test.env, got, test.want)
		}
		if hybridCongestion(false) != original || TCPCongestion != original {
			t.Fatal("auto leaked to other transports")
		}
	}
	t.Setenv("BP_HYBRID_AUTO", "0")
	t.Setenv("BP_HYBRID_AUTO_CC", "bbr")
	if hybridCongestion(true) != "cubic" {
		t.Fatal("auto leaked to manual mode")
	}
}

func TestHybridAutoBulkHintOnce(t *testing.T) {
	t.Setenv("BP_HYBRID_AUTO_CC", "bulk-bbr")
	t.Setenv("BP_HYBRID_AUTO", "0")
	if hybridClientRecords(nil).bulkBBR {
		t.Fatal("manual mode armed")
	}
	t.Setenv("BP_HYBRID_AUTO", "1")
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := hybridClientRecords(a)
	if !c.bulkBBR {
		t.Fatal("missing initial hint")
	}
	done := make(chan error, 1)
	go func() { _, err := io.CopyN(io.Discard, b, 2*tlsRecordPlaintextSize-1); done <- err }()
	buf := make([]byte, tlsRecordPlaintextSize)
	for _, n := range []int{len(buf) - 1, len(buf)} {
		if count, err := c.Write(buf[:n]); count != n || err != nil || c.bulkBBR != (n < len(buf)) {
			t.Fatal(n, count, err, c.bulkBBR)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
