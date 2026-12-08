package transport

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

type heldWSMuxClientClose struct {
	net.Conn
	armed   *atomic.Bool
	closing func()
	resume  <-chan struct{}
}

func (c *heldWSMuxClientClose) Close() error {
	if c.armed.Load() {
		c.closing()
		<-c.resume
	}
	return c.Conn.Close()
}

func TestWSSMuxClientKeepsPoolSlotUntilTheCarrierCloses(t *testing.T) {
	testWSSMuxClientPoolClose(t, false)
}

func TestWSSMuxClientCancellationReleasesSlotWhileCarrierCloses(t *testing.T) {
	testWSSMuxClientPoolClose(t, true)
}

func testWSSMuxClientPoolClose(t *testing.T, cancelDuringClose bool) {
	t.Helper()
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err == nil {
			defer conn.Close()
			_, _ = io.Copy(io.Discard, network.WSMuxStream(conn))
		}
	}))
	defer peer.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	closing, resume := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	releaseClose := sync.OnceFunc(func() { close(resume) })
	tlsDialer := tls.Dialer{Config: peer.Client().Transport.(*http.Transport).TLSClientConfig}
	dialer := websocket.Dialer{
		Subprotocols: []string{network.WSMuxBinaryProtocol},
		NetDialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := tlsDialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &heldWSMuxClientClose{
				Conn: conn, armed: &armed, closing: sync.OnceFunc(func() { close(closing) }), resume: resume,
			}, nil
		},
	}
	conn, _, err := dialer.DialContext(ctx, "wss"+strings.TrimPrefix(peer.URL, "https"), nil)
	if err != nil {
		releaseClose()
		t.Fatal(err)
	}
	defer conn.Close()
	defer releaseClose()
	armed.Store(true)

	cfg := smux.DefaultConfig()
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: 1, MaxSessions: 1,
		MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
	}, silentLogger())
	client.status.set("Connected (wssmux)")
	finish, reserved := client.beginPoolDial(client.poolLimit())
	if !reserved {
		t.Fatal("could not reserve a pending dial")
	}
	defer finish()
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.handleSession(conn, network.WSMuxOptions{NegotiatedVersion: 2}, finish)
	}()
	var session *smux.Session
	for session == nil {
		client.sessions.mu.Lock()
		for s := range client.sessions.sessions {
			session = s
		}
		client.sessions.mu.Unlock()
		select {
		case <-done:
			t.Fatal("data session exited before entering the pool")
		case <-ctx.Done():
			t.Fatal("data session never entered the pool")
		case <-time.After(time.Millisecond):
		}
	}
	go session.Close()
	select {
	case <-closing:
	case <-ctx.Done():
		t.Fatal("data session never started closing its carrier")
	}
	if client.DataReady() {
		t.Error("closing carrier still counted as usable")
	}
	if cancelDuringClose {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("generation shutdown waited for the carrier close to return")
		}
		if open := atomic.LoadInt32(&client.poolConnections); open != 0 {
			t.Fatalf("stopped generation retained %d carrier slots", open)
		}
		select {
		case <-client.poolLost:
			t.Fatal("stopped generation requested a replacement")
		default:
		}
		return
	}
	select {
	case <-client.poolLost:
		t.Fatal("the pool released its slot before the carrier closed")
	case <-time.After(100 * time.Millisecond):
	}
	if finish, reserved := client.beginPoolDial(client.poolLimit()); reserved {
		finish()
		t.Fatal("replacement dial exceeded the physical pool limit")
	}

	releaseClose()
	select {
	case <-client.poolLost:
	case <-ctx.Done():
		t.Fatal("closing the carrier never released its slot")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("carrier handler did not exit")
	}
	finish, reserved = client.beginPoolDial(client.poolLimit())
	if !reserved {
		t.Fatal("pool slot was still unavailable after its carrier closed")
	}
	finish()
}
