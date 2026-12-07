package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

func TestWSSMuxSingleControlEndpointSharesOneTimeout(t *testing.T) {
	const token = "single-control-test-token"
	for _, tt := range []struct {
		name        string
		budget      time.Duration
		firstStalls bool
	}{
		{name: "stalled upgrade consumes one round", budget: 600 * time.Millisecond, firstStalls: true},
		{name: "quick 503 leaves time for retry with a short budget", budget: 800 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int32
			upgrader := websocket.Upgrader{}
			peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := requests.Add(1)
				if tt.firstStalls {
					<-r.Context().Done()
					return
				}
				if attempt == 1 {
					http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
					return
				}
				clientProof, err := network.WSSServerProof(r.TLS, token)
				if err != nil || r.Header.Get("Authorization") != "Bearer "+clientProof {
					http.Error(w, "invalid client proof", http.StatusUnauthorized)
					return
				}
				proof, err := network.WSSServerAnswer(r.TLS, token)
				if err != nil {
					http.Error(w, "proof unavailable", http.StatusInternalServerError)
					return
				}
				headers := http.Header{network.WSSServerProofHeader: []string{proof}}
				if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
					conn.Close()
				}
			}))
			defer peer.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
				Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
				DialTimeOut: tt.budget,
			}, silentLogger())
			started := time.Now()
			conn, err := client.dialControl(ctx)
			if conn != nil {
				conn.Close()
			}
			if tt.firstStalls {
				if !errors.Is(err, context.DeadlineExceeded) || requests.Load() != 1 {
					t.Fatalf("stalled control round returned %v after %d upgrades, want one timed-out upgrade", err, requests.Load())
				}
				if elapsed := time.Since(started); elapsed > tt.budget+time.Second {
					t.Fatalf("stalled control round took %s with a %s budget", elapsed, tt.budget)
				}
			} else if err != nil || conn == nil || requests.Load() != 2 {
				t.Fatalf("control did not recover from the first failure: conn=%v, err=%v, upgrades=%d",
					conn != nil, err, requests.Load())
			}
		})
	}
}

func TestWSSMuxControlTLSAndUpgradeShareDeadline(t *testing.T) {
	const budget = 900 * time.Millisecond
	const tlsDelay = 500 * time.Millisecond
	var upgrades atomic.Int32
	peer := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		upgrades.Add(1)
		<-r.Context().Done()
	}))
	peer.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		time.Sleep(tlsDelay)
		return nil, nil
	}}
	peer.StartTLS()
	defer peer.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 4*budget)
	defer cancel()
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints:   network.NewEndpoints(peer.Listener.Addr().String()),
		Token:       "control-tls-budget",
		DialTimeOut: budget,
	}, silentLogger())
	started := time.Now()
	conn, err := client.dialControl(ctx)
	elapsed := time.Since(started)
	if conn != nil {
		conn.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) || upgrades.Load() != 1 || elapsed > budget+250*time.Millisecond {
		t.Fatalf("control returned %v after %v and %d upgrades, want one attempt within the shared %v budget",
			err, elapsed, upgrades.Load(), budget)
	}
}

func TestWSSMuxControlCanReconnectThroughASlowBackup(t *testing.T) {
	const token = "slow-control-test-token"
	const budget = 1200 * time.Millisecond
	const delay = 850 * time.Millisecond
	var primaryDials, backupDials atomic.Int32
	primary := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		primaryDials.Add(1)
		<-r.Context().Done()
	}))
	defer primary.Close()
	upgrader := websocket.Upgrader{}
	backup := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupDials.Add(1)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		if r.URL.Path != "/channel" {
			http.NotFound(w, r)
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			http.Error(w, "proof unavailable", http.StatusInternalServerError)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			conn.Close()
		}
	}))
	defer backup.Close()

	primaryAddr, backupAddr := primary.Listener.Addr().String(), backup.Listener.Addr().String()
	client := &WsMuxTransport{config: &WsMuxConfig{
		Endpoints: network.NewEndpoints(primaryAddr, backupAddr),
		Token:     token, Mode: config.WSSMUX, DialTimeOut: budget,
	}}
	client.logger = logrus.New()
	ctx, cancel := context.WithTimeout(t.Context(), 5*budget)
	defer cancel()

	for round := 1; round <= 4; round++ {
		conn, err := client.dialControl(ctx)
		if conn != nil {
			defer conn.Close()
			if got := conn.RemoteAddr().String(); got != backupAddr || client.config.Endpoints.Current() != backupAddr {
				t.Fatalf("control selected %s, want %s", got, backupAddr)
			}
			if primary, backup := primaryDials.Load(), backupDials.Load(); primary != 3 || backup != 3 {
				t.Fatalf("control attempts on primary and backup = %d and %d, want three each", primary, backup)
			}
			return
		}
		if err == nil {
			t.Fatalf("round %d returned no connection or error", round)
		}
	}
	t.Fatalf("control never connected after %d preferred and %d backup attempts", primaryDials.Load(), backupDials.Load())
}
