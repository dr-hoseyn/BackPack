package localproxy

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Make the read-ahead deterministic, independent of how TCP splits the request.
type bufferedHijacker struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (h *bufferedHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	// Only the raw socket can supply bytes after the buffered prefix.
	br := bufio.NewReader(strings.NewReader("early"))
	if _, err := br.Peek(5); err != nil {
		return nil, nil, err
	}
	return h.conn, bufio.NewReadWriter(br, bufio.NewWriter(h.conn)), nil
}

func TestConnectKeepsReadAheadInOrder(t *testing.T) {
	target := startEcho(t)
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	client.SetDeadline(time.Now().Add(2 * time.Second))
	req := httptest.NewRequest(http.MethodConnect, target, nil)
	h := &bufferedHijacker{httptest.NewRecorder(), server}
	done := make(chan struct{})
	go func() { defer close(done); (&httpProxy{}).ServeHTTP(h, req) }()
	br := bufio.NewReader(client)
	resp, err := http.ReadResponse(br, req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT: %v %v", resp, err)
	}
	if _, err := io.WriteString(client, "-late"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("early-late"))
	if _, err := io.ReadFull(br, got); err != nil || string(got) != "early-late" {
		t.Fatalf("tunnel bytes %q, err=%v", got, err)
	}
	client.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not finish")
	}
}
