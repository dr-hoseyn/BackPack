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

func TestWSSMuxCapacityRequestWaitsForALivePoolSlot(t *testing.T) {
	const token = "live-capacity-test-token"
	carriers := make(chan *websocket.Conn, 10)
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
			carriers <- conn
			_, _ = io.Copy(io.Discard, network.WSMuxStream(conn))
		}
	}))
	defer peer.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	cfg := smux.DefaultConfig()
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
		DialTimeOut: time.Second, ConnPoolSize: 1, MaxSessions: 2,
		MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
	}, silentLogger())
	defer func() { cancel(); client.WaitStopped() }()

	// At the live ceiling, losing one carrier still leaves the floor full.
	// Only the explicit capacity request should lead to another dial.
	receiveCarrier := func() *websocket.Conn {
		t.Helper()
		select {
		case conn := <-carriers:
			return conn
		case <-ctx.Done():
			t.Fatal("data carrier did not connect")
			return nil
		}
	}
	for range client.poolLimit() {
		client.state.Go(client.tunnelDialer)
	}
	first := receiveCarrier()
	receiveCarrier()
	for int(atomic.LoadInt32(&client.poolConnections)) != client.poolLimit() {
		select {
		case <-ctx.Done():
			t.Fatal("initial data carriers never filled the live pool")
		case <-time.After(time.Millisecond):
		}
	}

	request := client.control().asked
	for range 8 {
		request(time.Now())
	}
	select {
	case <-carriers:
		t.Fatal("request started a dial while the live pool was full")
	case <-time.After(100 * time.Millisecond):
	}
	first.Close()
	select {
	case <-carriers:
	case <-time.After(time.Second):
		t.Fatal("the queued capacity request was lost when a live pool slot opened")
	}
	select {
	case <-carriers:
		t.Fatal("coalesced capacity requests started an extra dial")
	case <-time.After(100 * time.Millisecond):
	}
}
