package e2e

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/backpack/backpack/internal/server"
)

func TestMPTCPMuxHalfClose(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires Linux MPTCP enabled")
	}
	testMuxHalfCloseTimeout(t, "mptcpmux")
}

func TestMPTCPMuxConcurrentForwardingAndShutdown(t *testing.T) {
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		t.Skip("requires Linux MPTCP enabled")
	}
	backend := startEchoBackend(t)
	port, entry := freePort(t), freePort(t)
	srv := baseServerConfig("mptcpmux", port, entry, backend.addr, "test-private-token-123456789")
	cli := baseClientConfig("mptcpmux", fmt.Sprintf("127.0.0.1:%d", port), srv.Token, nil)
	srv.TLSCertFile, srv.TLSKeyFile = testCert(t)
	srv.MPTCPScheduler = "adaptive"
	srv.MPTCPInteractivePort = entry
	cli.MPTCPCongestion = "reno"
	cli.WSSCAFile = srv.TLSCertFile
	ctx, cancel := context.WithCancel(t.Context())
	startServer := func() func() {
		gen, stop := context.WithCancel(ctx)
		node := server.NewServer(srv, gen)
		done := make(chan struct{})
		go func() { defer close(done); node.Start() }()
		return func() {
			stop()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Error("server shutdown timed out")
			}
		}
	}
	stop := startServer()
	defer func() { stop() }()
	tun := startClientAgainst(t, ctx, cli, entry, port)
	defer cancel()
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
	var decisions uint64
	var applied bool
	for _, socket := range mptcpmux.Snapshot().Sockets {
		if socket.Scheduler == "adaptive" {
			decisions += socket.Decisions
		}
		if socket.Congestion == "reno" {
			applied = true
		}
	}
	if decisions < 32 || !applied {
		t.Fatalf("missing admission decisions (%d) or congestion policy (%v)", decisions, applied)
	}
	stop()
	waitPortFree(t, port, 10*time.Second)
	waitPortFree(t, entry, 10*time.Second)
	stop = startServer()
	if err := tun.waitReady(45 * time.Second); err != nil {
		t.Fatalf("no recovery after server replacement: %v", err)
	}
	cancel()
	stop()
	tun.Stop()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
		if s := mptcpmux.Snapshot(); s.Active+s.Unknown == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("socket registrations survived shutdown")
}
