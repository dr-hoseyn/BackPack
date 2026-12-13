package network

import (
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

func TestHybridPressureActivePaths(t *testing.T) {
	now := time.Now()
	var h hybridHealth
	fast := mptcpmux.Path{RTTUS: 7000, Unacked: 1}
	slow := mptcpmux.Path{RTTUS: 37000, Retrans: 200}
	check := func(want int, ms int, paths ...mptcpmux.Path) {
		t.Helper()
		p, rtt := h.observe(paths, now)
		if p != want || rtt != time.Duration(ms)*time.Millisecond {
			t.Fatalf("penalty %d RTT %v for %+v", p, rtt, paths)
		}
	}
	check(0, 7, fast)
	check(0, 7, slow, fast)
	slow.Unacked = 1
	check(3, 37, fast, slow)
	check(3, 37, slow, fast)
	slow.Lost = 1
	check(8, 37, slow, fast)
	slow.Retransmits = 2
	check(16, 37, slow, fast)
	slow.Unacked = 0
	check(0, 7, fast, slow)
	check(4, 7, fast)
	now = now.Add(wsMuxRTTMaxAge)
	check(0, 7, fast)
	check(0, 7, fast, slow)
	check(4, 7, fast)
	check(0, 7, slow, fast)
	check(0, 0)
}
