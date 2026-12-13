package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxGenerationCancelsHijackedUpgrades(t *testing.T) {
	for _, path := range []string{"/channel", network.WSProbePath} {
		t.Run(path, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
			g := s.newGen(s.run.context())
			handler := s.tunnelHTTPServer(g).Handler
			entered, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				handler.ServeHTTP(wssMuxPausedUpgrade{ResponseWriter: w, entered: entered, resume: resume, blockResponse: true}, r)
			}))
			defer server.Close()
			defer close(resume)
			dialed := make(chan error, 1)
			go func() {
				conn, err := network.WebSocketDialer(ctx, nil, server.Listener.Addr().String(), "", path, 4*time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
				if conn != nil {
					conn.Close()
				}
				dialed <- err
			}()
			select {
			case <-entered:
			case err := <-dialed:
				t.Fatalf("dial ended before hijack: %v", err)
			case <-ctx.Done():
				t.Fatal("upgrade never reached response write")
			}
			s.run.stop()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("generation ended with a hijacked response still writing")
			}
			if err := <-dialed; err == nil {
				t.Fatal("canceled upgrade succeeded")
			}
			if s.controlChannel.IsSet() || g.seat.serving() {
				t.Fatal("canceled upgrade installed a control owner")
			}
		})
	}
}
