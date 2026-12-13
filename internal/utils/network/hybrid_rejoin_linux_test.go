package network

import (
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

// The outage benchmark tests a temporary link loss. Here withdraw an
// address instead and require a change in established subflow count.
func TestHybridRejoin(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_REJOIN") != "1" {
		t.Skip("requires tools/hybrid/suite.sh namespaces")
	}
	mode := os.Getenv("HY_REJOIN_MODE")
	if mode == "" {
		mode = "hybrid"
	}
	if mode != "hybrid" && mode != "mptcpmux" {
		t.Fatal("expected hybrid or mptcpmux")
	}
	t.Logf("rejoin transport %s", mode)
	p := makeHybridPair(t, mode)
	pressure, rtt := HybridPressure(p.carrier, true)
	var peers sync.WaitGroup
	peers.Go(func() {
		for {
			c, e := p.accept()
			if e != nil {
				return
			}
			peers.Go(func() { hybridEcho(c, 4096) })
		}
	})
	defer func() { p.close(); peers.Wait() }()
	streams := make([]net.Conn, 8)
	for i := range streams {
		c, err := p.open()
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		streams[i] = c
	}
	endpoint := func(args ...string) {
		args = append([]string{"-n", "bpserver", "mptcp", "endpoint"}, args...)
		if b, e := exec.Command("ip", args...).CombinedOutput(); e != nil {
			t.Fatalf("endpoint %s: %v %s", args, e, b)
		}
	}
	phase := 0
	check := func(want int) {
		phase++
		deadline := time.Now().Add(8 * time.Second)
		var wg sync.WaitGroup
		for i, c := range streams {
			wg.Go(func() {
				c.SetDeadline(deadline)
				b, r := make([]byte, 4096), make([]byte, 4096)
				for j := range 32 {
					if err := hybridExchange(c, b, r, i, int64(phase*100+j)); err != nil {
						t.Errorf("phase %d: %v", phase, err)
						return
					}
				}
			})
		}
		wg.Wait()
		for {
			paths, e := mptcpmux.Inspect(p.carrier)
			if e != nil {
				t.Fatal(e)
			}
			if len(paths) == want {
				// Expire the cached admission sample before each transition.
				time.Sleep(wsMuxSampleInterval + time.Millisecond)
				score := pressure()
				if rtt == nil || rtt(time.Now()) <= 0 {
					t.Fatal("missing live RTT")
				}
				if want == 1 && score < 4 {
					t.Fatalf("withdrawn path penalty %d", score)
				}
				t.Logf("pressure %d RTT %v", score, rtt(time.Now()))
				t.Logf("phase %d socket=%s established=%d paths=%+v", phase, p.carrier.LocalAddr(), len(paths), paths)
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected %d, got %+v", want, paths)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	check(2)
	endpoint("flush")
	check(1)
	if err := WaitMPTCPSubflows(t.Context(), p.carrier, 1); err != nil {
		t.Fatal(err)
	}
	joined := make(chan error, 1)
	go func() { joined <- WaitMPTCPSubflows(t.Context(), p.carrier, 2) }()
	select {
	case err := <-joined:
		t.Fatalf("admitted before rejoin: %v", err)
	case <-time.After(75 * time.Millisecond):
	}
	endpoint("add", "10.222.0.2", "dev", "s2", "id", "2", "signal")
	if err := <-joined; err != nil {
		t.Fatal(err)
	}
	check(2)
	check(2)
}
