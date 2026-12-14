package network

import (
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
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

// Reproduce a missing application digest independently of an incomplete
// payload. The sender must time out despite a successful receiver Write.
// This is deliberate fault injection, never a successful benchmark sample.
func TestHybridDigestReturnCut(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_DIGEST_CUT") != "1" {
		t.Skip("requires isolated c1 return path")
	}
	p := makeHybridPair(t, "hybrid")
	defer p.close()
	if paths := auditPaths(t, p, true); len(paths) != 1 {
		t.Fatal(paths)
	}
	sender, receiver := auditOpen(t, p)
	defer sender.Close()
	defer receiver.Close()
	payload := make([]byte, 1<<20)
	rand.New(rand.NewSource(317)).Read(payload)
	want := sha256.Sum256(payload)
	by := time.Now().Add(10 * time.Second)
	for _, c := range []net.Conn{sender, receiver} {
		if e := c.SetDeadline(by); e != nil {
			t.Fatal(e)
		}
	}
	sent := make(chan error, 1)
	go func() {
		n, e := sender.Write(payload)
		if e == nil && n != len(payload) {
			e = io.ErrShortWrite
		}
		sent <- e
	}()
	body := make([]byte, len(payload))
	n, e := io.ReadFull(receiver, body)
	if e != nil {
		t.Fatal(n, e)
	}
	if e = <-sent; e != nil {
		t.Fatal(e)
	}
	digest := sha256.Sum256(body)
	if digest != want {
		t.Fatal("corrupt payload")
	}
	// The namespace is discarded by the harness even if an assertion fails.
	shape := func(loss string) {
		if out, e := exec.Command("tc", "qdisc", "replace", "dev", "c1", "root", "netem", "loss", loss).CombinedOutput(); e != nil {
			t.Fatalf("tc %v %s", e, out)
		}
	}
	before := auditPaths(t, p, true)[0]
	shape("100%")
	if n, e := receiver.Write(digest[:]); n != len(digest) || e != nil {
		t.Fatal(n, e)
	}
	if e := sender.SetReadDeadline(time.Now().Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	var got [sha256.Size]byte
	if n, e := io.ReadFull(sender, got[:]); n != 0 || !os.IsTimeout(e) {
		t.Fatalf("digest crossed outage: %d %v", n, e)
	}
	during := auditPaths(t, p, true)[0]
	t.Logf("return cut payload=%d local_digest=32 remote_digest=0 before=%+v during=%+v", n, before, during)
	if during.Retrans <= before.Retrans {
		t.Fatal("no retransmission during outage")
	}
	shape("0%")
	// Observe a late digest on the same connection only for diagnosis.
	// Keep the original overall deadline and never resubmit the payload.
	if e := sender.SetReadDeadline(by); e != nil {
		t.Fatal(e)
	}
	if _, e := io.ReadFull(sender, got[:]); e != nil || got != want {
		t.Fatal("late digest", e)
	}
	t.Logf("return restored remote_digest=32 after=%+v", auditPaths(t, p, true)[0])
}
