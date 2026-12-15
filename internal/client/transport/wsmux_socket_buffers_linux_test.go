//go:build linux

package transport

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
)

func TestWSSMuxDataConnectionsUseOptInTCPBuffers(t *testing.T) {
	const token = "wssmux-data-socket-options-test"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			http.Error(w, "TLS binding unavailable", http.StatusInternalServerError)
			return
		}
		conn, err := upgrader.Upgrade(w, r, http.Header{network.WSSServerProofHeader: []string{proof}})
		if err == nil {
			conn.Close()
		}
	}))
	defer peer.Close()

	previousPin := network.PinTCPBuffers()
	t.Cleanup(func() { network.SetPinTCPBuffers(previousPin) })
	readBuffers := func(pin bool, receive, send int) [2]int {
		t.Helper()
		network.SetPinTCPBuffers(pin)
		client := NewWSMuxClient(t.Context(), &WsMuxConfig{
			Endpoints: network.NewEndpoints(peer.Listener.Addr().String()),
			Token:     token, Mode: config.WSSMUX, DialTimeOut: 2 * time.Second,
			SO_RCVBUF: receive, SO_SNDBUF: send,
		}, silentLogger())
		conn, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		buffers, err := network.MuxTCPBufferSizes(conn.NetConn())
		if err != nil {
			t.Fatal(err)
		}
		return buffers
	}

	const receive, send = 8 << 10, 12 << 10
	defaults := readBuffers(false, 0, 0)
	if got := readBuffers(false, receive, send); got != defaults {
		t.Errorf("buffers without pinning = %v, want kernel defaults %v", got, defaults)
	}
	if got, want := readBuffers(true, receive, send), ([2]int{2 * receive, 2 * send}); got != want {
		t.Errorf("pinned buffers = %v, want %v", got, want)
	}
	if got, want := readBuffers(true, 0, send), ([2]int{defaults[0], 2 * send}); got != want {
		t.Errorf("send-only pinning = %v, want %v", got, want)
	}
}
