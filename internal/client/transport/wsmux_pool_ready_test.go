package transport

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

func TestWSSMuxPoolReadyRequiresAUsableDataSession(t *testing.T) {
	for _, tt := range []struct {
		name  string
		valid bool
	}{
		{name: "mux setup failure"},
		{name: "usable carrier", valid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const token = "pool-readiness-test-token"
			upgraded := make(chan struct{})
			upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
			peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				proof, err := network.WSSServerAnswer(r.TLS, token)
				if err != nil {
					http.Error(w, "proof unavailable", http.StatusInternalServerError)
					return
				}
				headers := http.Header{}
				headers.Set(network.WSSServerProofHeader, proof)
				conn, err := upgrader.Upgrade(w, r, headers)
				if err == nil {
					defer conn.Close()
					close(upgraded)
					_, _ = io.Copy(io.Discard, network.WSMuxStream(conn))
				}
			}))
			defer peer.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cfg := smux.DefaultConfig()
			client := NewWSMuxClient(ctx, &WsMuxConfig{
				Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
				Mode: config.WSSMUX, DialTimeOut: time.Second, ConnPoolSize: 1, MaxSessions: 2,
				MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
			}, silentLogger())
			client.status.set("Connected (wssmux)")
			if client.DataReady() {
				t.Fatal("a control connection alone reported data readiness")
			}
			if !tt.valid {
				client.smuxConfig.MaxStreamBuffer = cfg.MaxReceiveBuffer + 1
			}
			if !client.startPoolDial(client.config.ConnPoolSize) {
				t.Fatal("warm-up did not reserve the first pool dial")
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				client.state.Wait()
			}()
			select {
			case <-upgraded:
			case <-ctx.Done():
				t.Fatal("data upgrade did not succeed")
			}
			if tt.valid {
				select {
				case <-client.poolReady:
				case <-ctx.Done():
					t.Fatal("usable carrier did not wake the pool")
				}
				_, tracked, _, _ := client.sessions.snapshot()
				if open, pending := atomic.LoadInt32(&client.poolConnections), atomic.LoadInt32(&client.dialingConnections); open != 1 || pending != 0 || tracked != 1 {
					t.Fatalf("readiness reported with %d open, %d pending, %d tracked carriers", open, pending, tracked)
				}
				if !client.DataReady() {
					t.Fatal("an established data carrier did not make WSSMux ready")
				}
				if client.startPoolDial(client.config.ConnPoolSize) {
					t.Fatal("warm-up reserved a dial beyond its target")
				}
				cancel()
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("data session did not finish")
			}
			if client.DataReady() {
				t.Fatal("a closed data carrier still counted toward readiness")
			}
			select {
			case <-client.poolReady:
				t.Fatal("unusable carrier sent a readiness event")
			default:
			}
			select {
			case <-client.poolLost:
				t.Fatal("failed setup or cancellation requested an early pool repair")
			default:
			}
			select {
			case <-client.poolDialFailed:
				if tt.valid {
					t.Fatal("a promoted carrier reported a failed dial")
				}
			default:
				if !tt.valid {
					t.Fatal("setup failure did not wake the warm-up repair")
				}
			}
			if open, pending := atomic.LoadInt32(&client.poolConnections), atomic.LoadInt32(&client.dialingConnections); open != 0 || pending != 0 {
				t.Fatalf("retired dial left %d open and %d pending carriers", open, pending)
			}
		})
	}
}
