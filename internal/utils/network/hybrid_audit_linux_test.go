package network

import (
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

// Use the same namespace fixture as TestHybridRejoin. Two separate
// carriers must fail independently even with reads outstanding.
func TestHybridCarrierFailure(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_AUDIT") != "1" {
		t.Skip("requires isolated MPTCP links")
	}
	start := func() hybridPair {
		p := makeHybridPair(t, "hybrid")
		if _, err := hybridPaths(p.carrier); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			for {
				c, err := p.accept()
				if err != nil {
					return
				}
				wg.Go(func() { hybridEcho(c, 4096) })
			}
		})
		t.Cleanup(func() { p.close(); wg.Wait() })
		return p
	}
	open := func(p hybridPair) net.Conn {
		c, err := p.open()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		c.SetDeadline(time.Now().Add(5 * time.Second))
		if err := hybridExchange(c, make([]byte, 4096), make([]byte, 4096), 0, 1); err != nil {
			t.Fatal(err)
		}
		return c
	}
	first, second := start(), start()
	good := open(second)
	done := make(chan error, 16)
	for range cap(done) {
		c := open(first)
		go func() { _, err := io.ReadFull(c, make([]byte, 1)); done <- err }()
	}
	if err := first.carrier.Close(); err != nil {
		t.Fatal(err)
	}
	for range cap(done) {
		select {
		case err := <-done:
			if err == nil || os.IsTimeout(err) {
				t.Fatalf("expected prompt read failure, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocked after complete carrier failure")
		}
	}
	if err := hybridExchange(good, make([]byte, 4096), make([]byte, 4096), 0, 2); err != nil {
		t.Fatal(err)
	}
	open(second)
	open(start())
}

// Measure repeated admission decisions with two live MPTCP carriers.
// The working set models 25k stream placements, without timing setup.
func TestHybridHealthCost(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_AUDIT") != "1" {
		t.Skip("requires isolated MPTCP links")
	}
	var cached, control [2]func() int
	for i := range cached {
		p := makeHybridPair(t, "hybrid")
		t.Cleanup(p.close)
		if _, err := hybridPaths(p.carrier); err != nil {
			t.Fatal(err)
		}
		cached[i], _ = HybridPressure(p.carrier, true)
		control[i], _ = WSMuxPressureWithRTT(p.carrier)
	}
	for r := 0; r < 3; r++ {
		for j := 0; j < 2; j++ {
			checks, label := cached, "hybrid"
			if (j+r)%2 != 0 {
				checks, label = control, "tcp"
			}
			before := mptcpmux.Snapshot().CPUSeconds
			now := time.Now()
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 125000 {
						checks[0]()
						checks[1]()
					}
				})
			}
			wg.Wait()
			elapsed := time.Since(now)
			cpu := mptcpmux.Snapshot().CPUSeconds - before
			fmt.Printf("HEALTH %s %d %.3f %.3f\n", label, r, float64(elapsed.Nanoseconds())/1e6, cpu*1e3)
		}
	}
}
