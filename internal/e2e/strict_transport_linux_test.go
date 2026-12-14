package e2e

import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestStrictTransportForwardAndRelease(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires MPTCP")
	}
	for _, mode := range []string{"tcp", "wssmux-mptcp"} {
		t.Run(mode, func(t *testing.T) {
			exerciseStrictForwarding(t, mode, 1)
		})
	}
}

func TestStrictTransportTwoCarriers(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires MPTCP")
	}
	t.Setenv("BP_WSSMUX_RTT_PREFERENCE", "1")
	exerciseStrictForwarding(t, "wssmux-mptcp", 2)
}

func exerciseStrictForwarding(t *testing.T, mode string, carriers int) {
	t.Helper()
	b := startEchoBackend(t)
	port, entry := freePort(t), freePort(t)
	srv := baseServerConfig(mode, port, entry, b.addr, "strict-transport-test-token-123456")
	cli := baseClientConfig(mode, fmt.Sprintf("127.0.0.1:%d", port), srv.Token, nil)
	if mode == "tcp" {
		srv.MPTCP, srv.MPTCPRequired = true, true
		cli.MPTCP, cli.MPTCPRequired = true, true
	}
	if mode == "wssmux-mptcp" {
		srv.TLSCertFile, srv.TLSKeyFile = testCert(t)
		cli.WSSCAFile = srv.TLSCertFile
		cli.ConnectionPool, cli.WSMuxMaxSessions, srv.WSSMuxMaxSessions = carriers, carriers, carriers
		srv.MuxCon = 64 / carriers
	}
	tun := runPair(t, srv, cli, entry, port)
	if err := tun.waitReady(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 24 {
		p := randomPayload(t, 32768+i)
		wg.Go(func() {
			if err := tun.roundTrip(p); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	tun.Stop()
	waitPortFree(t, port, 5*time.Second)
	waitPortFree(t, entry, 5*time.Second)
}

// Compare settled generations rather than counting a running pool as a leak.
func TestStrictTransportLifecycleResources(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires MPTCP")
	}
	var baseline sample
	var heap uint64
	for round := range 4 {
		if !t.Run(fmt.Sprintf("generation%d", round), TestStrictTransportForwardAndRelease) {
			return
		}
		current := settle()
		runtime.GC()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		t.Logf("generation=%d resources=%+v retained_heap=%d", round, current, mem.HeapAlloc)
		if current.openFiles == 0 {
			t.Fatal("missing fd count")
		}
		if round == 0 {
			baseline = current
			heap = mem.HeapAlloc
			continue
		}
		if current.openFiles > baseline.openFiles+2 || current.goroutines > baseline.goroutines+4 || mem.HeapAlloc > heap+4<<20 {
			t.Errorf("resource growth after repeated shutdown: %+v -> %+v, heap %d -> %d", baseline, current, heap, mem.HeapAlloc)
		}
	}
}
