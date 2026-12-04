package transport

import (
	"context"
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
