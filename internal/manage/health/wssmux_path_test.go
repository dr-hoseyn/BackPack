package health

import (
	"strings"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/manage/core"
	"github.com/backpack/backpack/internal/metrics"
)

func TestWSSMuxHealthUsesEnginePoolOnTheActiveRoute(t *testing.T) {
	for _, transport := range []string{"wssmux", "tcp", "udp"} {
		t.Run(transport, func(t *testing.T) {
			// No sockets can match the configured port. The engine is
			// carrying the connection on a backup with a different port.
			tunnel := core.Tunnel{Role: "client", Transport: transport, Addr: "127.0.0.1:0"}
			connected := true
			snap := metrics.Snapshot{
				Transport: transport, Taken: time.Now(), Connected: &connected, Peer: "127.0.0.1:1",
				Pool:      &metrics.PoolStats{Live: 2, Target: 2, Configured: 2},
				WSMuxData: &metrics.WSMuxDataStats{Idle: 1},
			}
			checks := pathChecks("test", tunnel, snap)
			var data bool
			for _, check := range checks {
				if check.Name == "Pool" {
					t.Errorf("socket pool guess contradicts WSSMux metrics: %+v", check)
				}
				if check.Name == "WSSMux data" && check.Level == CheckOK && strings.Contains(check.Detail, "2 live") {
					data = true
				}
			}
			if !data {
				t.Fatalf("active WSSMux data missing from Health: %+v", checks)
			}
		})
	}
}

func TestWSSMuxHealthFallsBackWhenEnginePoolEvidenceIsMissingOrStale(t *testing.T) {
	tunnel := core.Tunnel{Role: "client", Transport: "wssmux", Addr: "127.0.0.1:0"}
	for _, snap := range []metrics.Snapshot{
		{Taken: time.Now()},
		{Taken: time.Now().Add(-2 * time.Minute), WSMuxData: &metrics.WSMuxDataStats{}, Pool: &metrics.PoolStats{Live: 2}},
	} {
		checks := pathChecks("test", tunnel, snap)
		if len(checks) != 1 || checks[0].Name != "Pool" || checks[0].Level != CheckFail {
			t.Fatalf("expected socket fallback with missing or stale engine data, got %+v", checks)
		}
	}
}

func TestWSSMuxHealthWarnsWhenServerHasControlWithoutCarriers(t *testing.T) {
	tunnel := core.Tunnel{Role: "server", Transport: "tcp", Addr: "127.0.0.1:0"}
	connected := true
	snap := metrics.Snapshot{Taken: time.Now(), Connected: &connected, WSMuxAdmission: &metrics.WSMuxAdmissionStats{MaxCarriers: 2}}
	for _, check := range pathChecks("test", tunnel, snap) {
		if check.Name == "WSSMux admission" && check.Level == CheckWarn && strings.Contains(check.Detail, "0 live carriers") {
			return
		}
	}
	t.Fatal("Health did not warn about a connected WSSMux control channel with an empty server pool")
}
