package direct

import (
	"bufio"
	"io"
	"net"
	"net/http/httptest"
	"testing"
	"time"
)

// A hijacked connection is no longer visible to http.Server.Close, even
// while Upgrade is still writing its switching-protocols response.
type stalledUpgrade struct {
	*httptest.ResponseRecorder
	net.Conn
	writing chan struct{}
}

func (w *stalledUpgrade) Write(p []byte) (int, error) {
	close(w.writing)
	return w.Conn.Write(p)
}

func (w *stalledUpgrade) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w, bufio.NewReadWriter(bufio.NewReader(w.Conn), bufio.NewWriter(w.Conn)), nil
}

func TestDirectListenerRetiresInFlightUpgrade(t *testing.T) {
	l, err := listenWebSocket(&Config{Transport: TransportWS, Addr: "127.0.0.1:0"}, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	w := &stalledUpgrade{httptest.NewRecorder(), a, make(chan struct{})}
	r := httptest.NewRequest("GET", wsPath, nil)
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	done := make(chan struct{})
	go func() { defer close(done); l.server.Handler.ServeHTTP(w, r) }()
	select {
	case <-w.writing:
	case <-done:
		t.Fatal("upgrade failed before response write")
	case <-time.After(2 * time.Second):
		t.Fatal("upgrade never attempted response")
	}
	l.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("response write outlived listener")
	}
}

func TestDirectListenerDoesNotRetireAcceptedStream(t *testing.T) {
	cfg := &Config{Transport: TransportWS, Addr: "127.0.0.1:0", DialTimeout: 2 * time.Second}
	l, err := listenWebSocket(cfg, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	cfg.Addr = l.Addr().String()
	c, err := dialWebSocket(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	peer, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	l.Close()
	peer.SetDeadline(time.Now().Add(2 * time.Second))
	c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(c, "ok"); err != nil {
		t.Fatal(err)
	}
	var got [2]byte
	if _, err := io.ReadFull(peer, got[:]); err != nil || string(got[:]) != "ok" {
		t.Fatalf("accepted stream %q: %v", got, err)
	}
}
