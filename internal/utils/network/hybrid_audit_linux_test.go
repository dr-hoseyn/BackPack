package network

import (
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"runtime"
	"strconv"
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

// Hold the application reader behind a barrier. Cancel the writer while the
// peer window is exhausted and verify exactly the admitted prefix after the
// caller reuses its slice. Retire the carrier and check resource recovery.
func TestHybridCancelChurn(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_AUDIT") != "1" {
		t.Skip("requires isolated MPTCP links")
	}
	resources := func() (int, int) {
		f, e := os.ReadDir("/proc/self/fd")
		if e != nil {
			t.Fatal(e)
		}
		return len(f), runtime.NumGoroutine()
	}
	payload := make([]byte, 4<<20)
	rand.New(rand.NewSource(317)).Read(payload)
	buf := make([]byte, len(payload))
	run := func(t *testing.T) {
		p := makeHybridPair(t, "hybrid")
		defer p.close()
		auditPaths(t, p, true)
		a, b := auditOpen(t, p)
		defer a.Close()
		defer b.Close()
		owned := append([]byte(nil), payload...)
		type result struct {
			n int
			e error
		}
		done := make(chan result, 1)
		go func() { n, e := a.Write(owned); done <- result{n, e} }()
		// The write cannot fit in a one MiB stream window. Consume one
		// frame's worth, then stop returning credit.
		if _, e := io.ReadFull(b, buf[:65520]); e != nil {
			t.Fatal(e)
		}
		if e := a.SetWriteDeadline(time.Now().Add(-time.Millisecond)); e != nil {
			t.Fatal(e)
		}
		r := <-done
		clear(owned)
		if !os.IsTimeout(r.e) || r.n < 65520 || r.n >= len(buf) {
			t.Fatal(r)
		}
		if e := a.SetWriteDeadline(time.Now().Add(4 * time.Second)); e != nil {
			t.Fatal(e)
		}
		if _, e := io.ReadFull(b, buf[65520:r.n]); e != nil {
			t.Fatal(e)
		}
		if sha256.Sum256(buf[:r.n]) != sha256.Sum256(payload[:r.n]) {
			t.Fatal("corrupt admitted prefix")
		}
		// A marker on the same stream detects an unreported queued suffix.
		if n, e := a.Write([]byte("next")); n != 4 || e != nil {
			t.Fatal(n, e)
		}
		if _, e := io.ReadFull(b, buf[:4]); e != nil || string(buf[:4]) != "next" {
			t.Fatal(e, buf[:4])
		}
	}
	if !t.Run("warmup", run) {
		return
	}
	fd, g := resources()
	for i := range 24 {
		if !t.Run(strconv.Itoa(i), run) {
			return
		}
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	end := time.NewTimer(3 * time.Second)
	defer end.Stop()
	for {
		endFD, endG := resources()
		if endFD <= fd && endG <= g {
			t.Logf("fd %d -> %d, goroutines %d -> %d", fd, endFD, g, endG)
			return
		}
		select {
		case <-tick.C:
		case <-end.C:
			t.Fatalf("fd %d -> %d, goroutines %d -> %d", fd, endFD, g, endG)
		}
	}
}
