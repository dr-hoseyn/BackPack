// Package mptcpmux authenticates a logical MPTCP connection before either
// the control protocol or a pooled smux session can use it.
package mptcpmux

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtaci/smux"
)

// Transport owns raw on entry, including on failure. Both control and data
// sockets must cross this boundary before exchanging any BackPack bytes.
type Transport interface {
	Wrap(context.Context, net.Conn) (net.Conn, error)
}

var errFallback = errors.New("mptcpmux: MPTCP fallback refused")

func observeFallback(err error) {
	if errors.Is(err, errFallback) {
		fallbacks.Add(1)
	}
}

type endpoint struct {
	config  *tls.Config
	cc      string
	server  bool
	timeout time.Duration
}

// WithCongestion copies the endpoint before publication to concurrent users.
func WithCongestion(t Transport, name string) (Transport, error) {
	e, ok := t.(*endpoint)
	if !ok || len(name) > 15 {
		return nil, errors.New("invalid mptcp_congestion")
	}
	for _, ch := range name {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '-') {
			return nil, errors.New("invalid mptcp_congestion")
		}
	}
	copy := *e
	copy.cc = name
	return &copy, nil
}

func tls13() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13}
}

func Server(cert, key string) (Transport, error) {
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, err
	}
	cfg := tls13()
	cfg.Certificates = []tls.Certificate{pair}
	return &endpoint{config: cfg, server: true, timeout: 10 * time.Second}, nil
}

func Client(addr, name, ca string, timeout time.Duration) (Transport, error) {
	if name == "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		name = host
	}
	if name == "" {
		return nil, errors.New("mptcpmux needs a TLS server name")
	}
	cfg := tls13()
	cfg.ServerName = name
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("mptcpmux: empty or invalid CA bundle")
		}
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &endpoint{config: cfg, timeout: timeout}, nil
}

func (e *endpoint) handshake(ctx context.Context, raw net.Conn) (*tls.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	var conn *tls.Conn
	if e.server {
		conn = tls.Server(raw, e.config)
	} else {
		conn = tls.Client(raw, e.config)
	}
	if err := conn.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	return conn, nil
}

func (e *endpoint) Wrap(ctx context.Context, raw net.Conn) (net.Conn, error) {
	tcp, ok := raw.(*net.TCPConn)
	if !ok {
		raw.Close()
		return nil, fmt.Errorf("mptcpmux: expected native socket, got %T", raw)
	}
	if _, err := Inspect(tcp); err != nil {
		observeFallback(err)
		rejected.Add(1)
		raw.Close()
		return nil, fmt.Errorf("mptcpmux: negotiation rejected: %w", err)
	}
	cc, err := configureCC(tcp, e.cc)
	if err != nil {
		raw.Close()
		return nil, fmt.Errorf("mptcpmux congestion control: %w", err)
	}
	secure, err := e.handshake(ctx, raw)
	if err != nil {
		handshakeFailures.Add(1)
		raw.Close()
		return nil, fmt.Errorf("mptcpmux TLS 1.3: %w", err)
	}
	// The first data exchange can itself expose a fallback.
	paths, err := Inspect(tcp)
	if err != nil {
		observeFallback(err)
		rejected.Add(1)
		raw.Close()
		return nil, fmt.Errorf("mptcpmux: after handshake: %w", err)
	}
	c := &connection{Conn: secure, congestion: cc, tcp: tcp, done: make(chan struct{})}
	c.latest.Store(measure(nil, paths, time.Now()))
	live.Store(c, struct{}{})
	go c.watch(ctx)
	return c, nil
}

type connection struct {
	net.Conn
	tcp        *net.TCPConn
	congestion string
	done       chan struct{}
	once       sync.Once
	session    atomic.Pointer[smux.Session]
	latest     atomic.Pointer[sample]
	admission  atomic.Pointer[Admission]
}

// Monitor sockets, never streams. Keep an individual path outage inside
// the kernel while any established subflow remains.
func (c *connection) watch(ctx context.Context) {
	ticker := time.NewTicker(samplePeriod)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ctx.Done():
			c.Close()
			return
		case <-ticker.C:
			paths, err := Inspect(c.tcp)
			if err != nil {
				select {
				case <-c.done:
					return
				default:
				}
				observeFallback(err)
				connectionErrors.Add(1)
				c.Close()
				return
			}
			c.latest.Store(measure(c.latest.Load(), paths, time.Now()))
		}
	}
}

func (c *connection) Close() error {
	var err error
	c.once.Do(func() {
		live.Delete(c)
		close(c.done)
		err = c.Conn.Close()
	})
	return err
}

// TrackSession associates diagnostics with the socket for its lifetime.
// Session shutdown closes the same connection and drops the registration.
func TrackSession(conn net.Conn, session *smux.Session) {
	if c, ok := conn.(*connection); ok {
		c.session.Store(session)
	}
}
