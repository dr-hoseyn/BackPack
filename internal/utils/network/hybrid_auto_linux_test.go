package network

import (
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This test owns a disposable guest interface. Keep the stream cohort open
// through the entire RTT change and verify each echo on its original socket.
func TestHybridAutoTransition(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_AUTO_TRANSITION") != "1" {
		t.Skip("requires disposable guest")
	}
	t.Setenv("BP_HYBRID_AUTO", "1")
	t.Setenv("HY_SINGLE_PATH", "1")
	var echo, send sync.WaitGroup
	t.Cleanup(echo.Wait)
	pool := make([]hybridPair, 2)
	for i := range pool {
		pair := makeHybridPair(t, "hybrid")
		pool[i] = pair
		t.Cleanup(pair.close)
		echo.Go(func() {
			for {
				c, e := pair.accept()
				if e != nil {
					return
				}
				echo.Go(func() { hybridEcho(c, 4096) })
			}
		})
	}
	var ops atomic.Int64
	stop := make(chan struct{})
	defer func() { close(stop); send.Wait() }()
	for i := range 16 {
		c, err := pool[i%2].open()
		if err != nil {
			t.Fatal(err)
		}
		send.Go(func() {
			defer c.Close()
			p, q := make([]byte, 4096), make([]byte, 4096)
			for seq := int64(1); ; seq++ {
				select {
				case <-stop:
					return
				default:
				}
				c.SetDeadline(time.Now().Add(5 * time.Second))
				if err := hybridExchange(c, p, q, i, seq); err != nil {
					t.Error(i, err)
					return
				}
				ops.Add(1)
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	change := func(args ...string) {
		b, e := exec.Command("tc", append([]string{"qdisc"}, args...)...).CombinedOutput()
		if e != nil {
			t.Fatal(e, string(b))
		}
	}
	var policy HybridPool
	for _, phase := range []string{"initial", "delay", "recover"} {
		switch phase {
		case "delay":
			change("replace", "dev", "c1", "root", "netem", "delay", "95ms")
		case "recover":
			change("del", "dev", "c1", "root")
		}
		want, peers := 2, 0
		if phase == "delay" {
			want, peers = 10, 4
		}
		started := time.Now()
		before := ops.Load()
		for tick := 1; ; tick++ {
			time.Sleep(time.Second)
			var window HybridWindow
			high := 0
			for _, p := range pool {
				window.Add(p.carrier, p.live())
				for _, flag := range p.auto {
					if flag.Load() {
						high++
					}
				}
			}
			now := time.Now()
			delta := ops.Load() - before
			rate := int(float64(delta) * 65536 / now.Sub(started).Seconds() / 1e6)
			target, valid := policy.Target(now, window, rate, 2, 16)
			if window.streams != 16 || !valid || t.Failed() {
				t.Fatalf("invalid active cohort: %+v", window)
			}
			if tick >= 2 && high == peers && target == want && delta > 0 {
				t.Logf("phase=%s target=%d delayed_peers=%d elapsed_ms=%d ops=%d", phase, target, high, now.Sub(started).Milliseconds(), delta)
				break
			}
			if tick >= 12 {
				t.Fatalf("phase=%s target=%d delayed_peers=%d %+v", phase, target, high, window)
			}
		}
	}
}
