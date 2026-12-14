package localproxy

import (
	"bufio"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/backpack/backpack/internal/socks"
	"github.com/backpack/backpack/internal/tunnel/bridge"
)

// A minimal HTTP proxy: CONNECT for HTTPS (and any TCP the client tunnels
// through it) plus plain HTTP forwarding. It is the same idea as the SOCKS5
// proxy for clients that speak HTTP-proxy instead — browsers, and tools that
// only take an http_proxy setting.

// serveHTTP runs the HTTP proxy on addr until ctx is cancelled. auth is nil for
// no-auth (loopback behind an authenticated tunnel) or a checker for Basic
// Proxy-Authorization.
func serveHTTP(ctx context.Context, addr string, auth socks.AuthFunc) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p := &httpProxy{auth: auth, transport: newForwardTransport(ctx)}
	srv := &http.Server{
		Addr:        addr,
		Handler:     p,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	closed := make(chan struct{})
	context.AfterFunc(ctx, func() {
		srv.Close()
		close(closed)
	})
	err := srv.ListenAndServe()
	cancel() // also release the closer on bind failure
	<-closed
	// Server.Close does not wait for handlers or close hijacked connections.
	p.mu.Lock()
	p.stopped = true
	p.mu.Unlock()
	p.active.Wait()
	p.transport.CloseIdleConnections()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

type httpProxy struct {
	auth      socks.AuthFunc
	transport *http.Transport

	mu      sync.Mutex
	stopped bool
	active  sync.WaitGroup
}

func (p *httpProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.active.Add(1)
	p.mu.Unlock()
	defer p.active.Done()
	if !p.authorized(r) {
		w.Header().Set("Proxy-Authenticate", `Basic realm="backpack"`)
		http.Error(w, "proxy authentication required", http.StatusProxyAuthRequired)
		return
	}
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r)
		return
	}
	p.handleHTTP(w, r)
}

// authorized checks Basic Proxy-Authorization when a checker is configured.
func (p *httpProxy) authorized(r *http.Request) bool {
	if p.auth == nil {
		return true
	}
	parts := strings.SplitN(r.Header.Get("Proxy-Authorization"), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Basic") {
		return false
	}
	raw, err := base64.StdEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	up := strings.SplitN(string(raw), ":", 2)
	if len(up) != 2 {
		return false
	}
	return p.auth(up[0], up[1])
}

// handleConnect tunnels raw bytes to the requested host (HTTPS and anything
// else over CONNECT): hijack the client socket, dial the target, pipe both.
func (p *httpProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	dst, err := socks.DialTargetContext(r.Context(), "tcp", r.Host, 15*time.Second)
	if err != nil {
		http.Error(w, "cannot reach destination", http.StatusBadGateway)
		return
	}
	defer dst.Close()

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijacking unsupported", http.StatusInternalServerError)
		return
	}
	client, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer client.Close()

	stop := context.AfterFunc(r.Context(), func() { client.Close() })
	_, err = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
	stop()
	if err != nil {
		return
	}
	// The HTTP parser can read part of the tunnel's first message along
	// with the headers. Drain those bytes before reading the raw socket.
	var source net.Conn = client
	if rw.Reader.Buffered() > 0 {
		source = &connectReader{Conn: client, reader: rw.Reader}
	}
	bridge.Join(r.Context(), source, dst)
}

type connectReader struct {
	net.Conn
	reader *bufio.Reader
}

func (c *connectReader) Read(b []byte) (int, error) {
	// An EOF through net/http can cancel the request on a TCP half-close.
	if c.reader.Buffered() == 0 {
		return c.Conn.Read(b)
	}
	return c.reader.Read(b)
}
func (c *connectReader) UnderlyingConn() net.Conn { return c.Conn }

// handleHTTP forwards a plain (non-CONNECT) HTTP request and streams the reply.
func (p *httpProxy) handleHTTP(w http.ResponseWriter, r *http.Request) {
	r.RequestURI = ""
	r.Header.Del("Proxy-Authorization")
	r.Header.Del("Proxy-Connection")

	resp, err := p.transport.RoundTrip(r)
	if err != nil {
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

// Each service owns its connection pool. A pooled dial can outlive the request
// which started it, so bound it by the service lifetime as well.
func newForwardTransport(owner context.Context) *http.Transport {
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := context.AfterFunc(owner, cancel)
			defer stop()
			return socks.DialTargetContext(ctx, network, addr, 15*time.Second)
		},
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}
