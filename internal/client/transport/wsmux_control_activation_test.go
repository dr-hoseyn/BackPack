package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

func openWSMuxControlForActivation(t *testing.T) (*WsMuxTransport, *websocket.Conn, <-chan struct{}) {
	t.Helper()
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
	t.Cleanup(peer.Close)

	metrics.ClearPeer()
	t.Cleanup(metrics.ClearPeer)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
		ConnPoolSize: 1, DialTimeOut: time.Second}, silentLogger())
	t.Cleanup(client.state.Stop)
	conn, err := client.dialControl(client.state.Ctx())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return client, conn, closed
}

func TestWSSMuxDoesNotPublishAControlConnectionRejectedDuringStop(t *testing.T) {
	client, conn, closed := openWSMuxControlForActivation(t)
	// TLS and WebSocket authentication succeeded, but shutdown sealed the
	// generation before the control socket could be installed.
	client.state.Stop()
	client.activateControl(conn)
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the rejected control socket was left open")
	}
	if got := client.state.WSConn(); got != nil {
		t.Fatal("the stopped generation retained the rejected control socket")
	}
	if client.Running() || metrics.SnapshotPeer() != "" || *metrics.SnapshotConnected() {
		t.Fatal("the stopped generation reported a connection it had rejected")
	}
}

type blockedWSMuxActivationLog struct {
	reached func()
	resume  <-chan struct{}
}

func (l blockedWSMuxActivationLog) Levels() []logrus.Level {
	return []logrus.Level{logrus.InfoLevel}
}

func (l blockedWSMuxActivationLog) Fire(entry *logrus.Entry) error {
	if entry.Message == "control channel established successfully" {
		l.reached()
		<-l.resume
	}
	return nil
}

func TestWSSMuxControlActivationCannotPublishStatusAfterShutdownClearsIt(t *testing.T) {
	client, conn, _ := openWSMuxControlForActivation(t)
	logging, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	client.logger.AddHook(blockedWSMuxActivationLog{reached: func() { close(logging) }, resume: resume})
	done := make(chan struct{})
	go func() { defer close(done); client.activateControl(conn) }()
	select {
	case <-logging:
	case <-time.After(2 * time.Second):
		t.Fatal("control activation did not accept the socket")
	}

	// Model recovery sealing the generation and clearing its published peer
	// while activation is still completing.
	client.state.Stop()
	client.status.set("")
	metrics.ClearPeer()
	release()
	<-done
	if client.Running() || metrics.SnapshotPeer() != "" || *metrics.SnapshotConnected() {
		t.Fatal("a stopped generation republished connected status")
	}
}
