package mptcpmux

import (
	"sync"
	"testing"
	"time"
)

func link(id uint32) Path { return Path{ID: id, Identified: true, Window: 65536, CWND: 10, RTT: 10000} }

func TestMPTCPMuxReorderingDoesNotMixCounters(t *testing.T) {
	start := time.Now()
	a, b := link(1), link(2)
	a.Acked = 9999
	s := measure(nil, []Path{a, b}, start)
	b.Received = 400
	s = measure(s, []Path{b, a}, start.Add(samplePeriod))
	if s.paths[0].RX != 200 || s.paths[1].TX != 0 || s.created != 2 || s.retired != 0 {
		t.Fatal(s)
	}
	a.Acked = 1
	s = measure(s, []Path{a}, start.Add(2*samplePeriod))
	if s.paths[0].TX != 0 || s.retired != 1 {
		t.Fatal(s)
	}
	if measure(s, nil, start) != s {
		t.Fatal("out of order sample accepted")
	}
	a.Acked += 600
	s = measure(s, []Path{a, b}, start.Add(3*samplePeriod))
	if s.created != 3 || s.resumed != 1 || s.resumeMS != 2000 {
		t.Fatal(s)
	}
	s = measure(s, []Path{b}, start.Add(10*samplePeriod))
	if s.paths[0].RX != 0 {
		t.Fatal("stale rate")
	}
}

func TestMPTCPMuxDemandAndHysteresis(t *testing.T) {
	p := link(3)
	var s *sample
	now := time.Now()
	next := func(want string) {
		t.Helper()
		now = now.Add(samplePeriod)
		s = measure(s, []Path{p}, now)
		if s.paths[0].State != want {
			t.Fatalf("want %s got %+v", want, s.paths[0])
		}
	}
	for range 4 {
		next("healthy")
	}
	p.RTT = 90000
	next("latency_spike")
	p.RTT = 10000
	p.Acked += 100000
	next("healthy")
	p.Queue = 20
	p.Acked += 100
	next("healthy")
	p.Acked += 100
	next("degraded")
	p.Window = 0
	next("receiver_limited")
	p.Queue = 0
	p.Window = 100
	next("healthy")
	p.InFlight = 1
	next("pending")
	next("stalled")
	next("stalled")
	if s.stalls != 1 || s.surviving != 0 {
		t.Fatal(s)
	}
	p.Acked += 2000
	next("healthy")
	if s.paths[0].Weight != 20 || s.resumed != 1 {
		t.Fatal(s)
	}
	p.Retrans++
	p.Segments += 100
	p.Acked += 500
	next("congested")
}

func TestMPTCPMuxSchedulingAndPressure(t *testing.T) {
	now := time.Now()
	low, fast := link(1), link(2)
	fast.RTT = 90000
	fast.Delivery = 125000000
	cost := func(mode string, interactive bool, paths ...Path) int {
		t.Helper()
		if err := ValidateScheduler(mode, 443); err != nil {
			t.Fatal(err)
		}
		c := new(connection)
		c.latest.Store(measure(nil, paths, now))
		return NewAdmission(c, mode).Cost(now, interactive, 0, 0)
	}
	for _, mode := range []string{"adaptive", "min-rtt", "throughput", "congestion", "backup"} {
		bad := fast
		bad.Queue = 1 << 20
		bad.RTT = 1
		if cost(mode, false, bad) <= cost(mode, false, low) {
			t.Fatal(mode)
		}
	}
	if cost("min-rtt", false, low) >= cost("min-rtt", false, fast) ||
		cost("throughput", false, low) <= cost("throughput", false, fast) ||
		cost("backup", false, low, fast) >= cost("backup", false, low) ||
		cost("", true, low) >= cost("", true, fast) ||
		cost("", false, low) <= cost("", false, fast) {
		t.Fatal("wrong policy preference")
	}
	if ValidateScheduler("fake", 443) == nil || ValidateScheduler("", -1) == nil || ValidateScheduler("", 65536) == nil {
		t.Fatal("invalid scheduling accepted")
	}
}

func TestMPTCPMuxConcurrentAdmission(t *testing.T) {
	c := new(connection)
	a := NewAdmission(c, "adaptive")
	now := time.Now()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				a.Cost(now, false, 50000, 0)
				a.Selected()
			}
		})
	}
	for range 200 {
		c.latest.Store(measure(nil, []Path{link(1)}, now))
	}
	wg.Wait()
	if a.selected.Load() != 8000 || a.Cost(now.Add(4*samplePeriod), true, 1, 1) < 800000 {
		t.Fatal("stale or lost")
	}
}

func BenchmarkAdmission(b *testing.B) {
	c := new(connection)
	a := NewAdmission(c, "adaptive")
	now := time.Now()
	c.latest.Store(measure(nil, []Path{link(1), link(2)}, now))
	b.ReportAllocs()
	for b.Loop() {
		a.Cost(now, true, 20, 1)
	}
}
