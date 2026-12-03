package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
)

func TestWSSMuxDoesNotPublishAControlConnectionRejectedDuringStop(t *testing.T) {
	const token = "control-activation-test-token"
	closed := make(chan struct{})
	upgrader := websocket.Upgrader{}
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			defer conn.Close()
			_, _, _ = conn.ReadMessage()
			close(closed)
		}
	}))
	defer peer.Close()

	metrics.ClearPeer()
	defer metrics.ClearPeer()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
		ConnPoolSize: 1, DialTimeOut: time.Second}, silentLogger())
	defer client.state.Stop()
	conn, err := client.dialControl(client.state.Ctx())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// TLS and WebSocket authentication succeeded, but shutdown sealed the
	// generation before the control socket could be installed.
	client.state.Stop()
	client.activateControl(conn)
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("the rejected control socket was left open")
	}
	if got := client.state.WSConn(); got != nil {
		t.Fatal("the stopped generation retained the rejected control socket")
	}
	if client.Running() || metrics.SnapshotPeer() != "" || *metrics.SnapshotConnected() {
		t.Fatal("the stopped generation reported a connection it had rejected")
	}
}
