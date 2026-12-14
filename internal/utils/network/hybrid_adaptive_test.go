package network

import (
	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/xtaci/smux"
	"testing"
	"time"
)

func TestHybridTrend(t *testing.T) {
	var h hybridTrend
	now := time.Unix(1, 0)
	path := mptcpmux.Path{InFlight: 1, RTT: 90000}
	check := func(ms uint32, want int) {
		t.Helper()
		now = now.Add(50 * time.Millisecond)
		path.RTT = ms * 1000
		if got := h.observe([]mptcpmux.Path{path}, now); got != want {
			t.Fatalf("%d ms penalty %d want %d", ms, got, want)
		}
	}
	check(90, 0)
	check(175, 0)
	check(90, 0)
	check(150, 0)
	check(150, 5)
	check(90, 0)
	check(160, 0)
	now = now.Add(wsMuxRTTMaxAge)
	check(160, 0)
	path.InFlight = 0
	check(1000, 0)
	path.InFlight = 1
	check(80, 0)
	check(160, 0)
	if h.observe([]mptcpmux.Path{path, path}, now) != 0 {
		t.Fatal("multi-path trend")
	}
	check(160, 0)
}
func TestHybridPoolLoss(t *testing.T) {
	idle := mptcpmux.Path{Lost: 8}
	live := mptcpmux.Path{InFlight: 1, Retrans: 500}
	lost := mptcpmux.Path{InFlight: 4, Lost: 1}
	retry := mptcpmux.Path{InFlight: 4, Retransmits: 1}
	for _, tc := range []struct {
		p    []mptcpmux.Path
		want bool
	}{
		{nil, false}, {[]mptcpmux.Path{idle, live}, false}, {[]mptcpmux.Path{idle, lost}, true}, {[]mptcpmux.Path{retry, lost}, true}, {[]mptcpmux.Path{retry, live}, false},
	} {
		if hybridStalled(tc.p) != tc.want {
			t.Fatal(tc.p)
		}
	}
}
func TestHybridCongestionScope(t *testing.T) {
	original := TCPCongestion
	for _, cc := range []string{"cubic", "bbr", "", "unknown"} {
		t.Setenv("BP_HYBRID_CC", cc)
		want := original
		if cc == "cubic" || cc == "bbr" {
			want = cc
		}
		if hybridCongestion(true) != want || hybridCongestion(false) != original || TCPCongestion != original {
			t.Fatal(cc)
		}
	}
}

func TestHybridResponderPolicy(t *testing.T) {
	cfg := smux.DefaultConfig()
	for _, policy := range []string{"1", "responder", "0", "invalid", ""} {
		t.Setenv("BP_HYBRID_YIELD", policy)
		for _, version := range []int{2, 1} {
			cfg.Version = version
			for _, opener := range []bool{false, true} {
				EnableHybridBatching(cfg, &webSocketStream{announceOpen: opener})
				want := version == 2 && (policy == "1" || (policy == "responder" && !opener))
				if cfg.YieldForBatch != want {
					t.Fatalf("policy %q v%d opener %t got %t", policy, version, opener, cfg.YieldForBatch)
				}
			}
		}
		cfg.Version = 2
		EnableHybridBatching(cfg, (*webSocketStream)(nil))
		if cfg.YieldForBatch || cfg.BatchWrites {
			t.Fatal("typed nil negotiated framed writes")
		}
	}
}

func TestHybridMediumPolicy(t *testing.T) {
	t.Setenv("BP_HYBRID_DIRECT", "0")
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	for _, policy := range []string{"responder", "1", "0", "invalid", ""} {
		t.Setenv("BP_HYBRID_OWN_MEDIUM", policy)
		for _, open := range []bool{false, true} {
			EnableHybridBatching(cfg, &webSocketStream{announceOpen: open})
			want := policy == "1" || (policy == "responder" && !open)
			if cfg.OwnMediumWrites != want || cfg.DirectBatch {
				t.Fatalf("policy=%q open=%t own=%t", policy, open, cfg.OwnMediumWrites)
			}
		}
		EnableHybridBatching(cfg, nil)
		if cfg.OwnMediumWrites {
			t.Fatal("unframed")
		}
		cfg.Version = 1
		EnableHybridBatching(cfg, &webSocketStream{})
		if cfg.OwnMediumWrites {
			t.Fatal("v1")
		}
		cfg.Version = 2
	}
}

func TestHybridDirectNegotiation(t *testing.T) {
	cfg := smux.DefaultConfig()
	for _, enabled := range []string{"1", "0", "invalid", ""} {
		t.Setenv("BP_HYBRID_DIRECT", enabled)
		t.Setenv("BP_HYBRID_OWN_MEDIUM", enabled)
		for _, version := range []int{2, 1} {
			cfg.Version = version
			EnableHybridBatching(cfg, &webSocketStream{})
			if cfg.DirectBatch != (version == 2 && enabled == "1") || cfg.OwnMediumWrites != cfg.DirectBatch {
				t.Fatal(enabled, version)
			}
			EnableHybridBatching(cfg, nil)
			if cfg.DirectBatch || cfg.OwnMediumWrites {
				t.Fatal("unframed")
			}
		}
	}
}

func TestHybridAdaptiveNegotiation(t *testing.T) {
	t.Setenv("BP_HYBRID_YIELD", "1")
	t.Setenv("BP_HYBRID_COMPACT", "1")
	t.Setenv("BP_HYBRID_SHORT_WRITES", "1")
	t.Setenv("BP_HYBRID_GROW_WINDOW", "1")
	cfg := smux.DefaultConfig()
	for _, version := range []int{2, 1} {
		cfg.Version = version
		EnableHybridBatching(cfg, &webSocketStream{})
		if cfg.YieldForBatch != (version == 2) || cfg.CompactWrites != (version == 2) || cfg.PreferShortWrites != (version == 2) || cfg.GrowReceiveWindow != (version == 2) {
			t.Fatal(version)
		}
	}
	cfg.Version = 2
	EnableHybridBatching(cfg, nil)
	if cfg.YieldForBatch || cfg.CompactWrites || cfg.PreferShortWrites || cfg.GrowReceiveWindow {
		t.Fatal("unframed")
	}
}
