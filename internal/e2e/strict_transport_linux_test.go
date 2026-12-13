package e2e

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func TestStrictTransportForwardAndRelease(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires MPTCP")
	}
	for _, mode := range []string{"tcp", "wssmux"} {
		t.Run(mode, func(t *testing.T) {
			b := startEchoBackend(t)
			port, entry := freePort(t), freePort(t)
			srv := baseServerConfig(mode, port, entry, b.addr, "strict-transport-test-token-123456")
			cli := baseClientConfig(mode, fmt.Sprintf("127.0.0.1:%d", port), srv.Token, nil)
			srv.MPTCP, srv.MPTCPRequired = true, true
			cli.MPTCP, cli.MPTCPRequired = true, true
			if mode == "wssmux" {
				srv.TLSCertFile, srv.TLSKeyFile = testCert(t)
				cli.WSSCAFile = srv.TLSCertFile
				cli.ConnectionPool, cli.WSMuxMaxSessions, srv.WSSMuxMaxSessions = 1, 1, 1
				srv.MuxCon = 64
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
		})
	}
}
