package e2e

import (
	"fmt"
	"github.com/backpack/backpack/internal/mptcpmux"
	"os"
	"sync"
	"testing"
	"time"
)

func TestMPTCPMuxConcurrentForwardingAndShutdown(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires Linux MPTCP enabled")
	}
	backend := startEchoBackend(t)
	port, entry := freePort(t), freePort(t)
	srv := baseServerConfig("mptcpmux", port, entry, backend.addr, "test-private-token-123456789")
	cli := baseClientConfig("mptcpmux", fmt.Sprintf("127.0.0.1:%d", port), srv.Token, nil)
	srv.TLSCertFile, srv.TLSKeyFile = testCert(t)
	cli.WSSCAFile = srv.TLSCertFile
	tun := runPair(t, srv, cli, entry, port)
	if err := tun.waitReady(20 * time.Second); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 32 {
		payload := randomPayload(t, 32<<10)
		wg.Go(func() {
			if err := tun.roundTrip(payload); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if s := mptcpmux.Snapshot(); s.Active < 4 {
		t.Fatalf("missing verified control and pool sockets: %+v", s)
	}
	tun.Stop()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
		if s := mptcpmux.Snapshot(); s.Active+s.Unknown == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("socket registrations survived shutdown")
}
