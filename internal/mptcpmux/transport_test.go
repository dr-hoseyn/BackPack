package mptcpmux

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"testing"
	"time"
)

func TestStrictTransportRejectsOrdinaryTCPBeforeWriting(t *testing.T) {
	var lc net.ListenConfig
	lc.SetMultipathTCP(false)
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if CheckListener(l) == nil {
		t.Fatal("ordinary listener accepted")
	}
	var d net.Dialer
	d.SetMultipathTCP(true)
	c, err := d.DialContext(t.Context(), "tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	p, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	e, err := Client(l.Addr().String(), "", "", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.Wrap(t.Context(), c); err == nil {
		t.Fatal("TCP fallback accepted")
	}
	p.SetDeadline(time.Now().Add(time.Second))
	if n, err := p.Read(make([]byte, 1)); n != 0 || err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected closed socket, got %d %v", n, err)
	}
}

func TestHandshakeRequiresVerifiedTLS13(t *testing.T) {
	srv := httptest.NewTLSServer(nil)
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	for _, tc := range []struct {
		name               string
		trusted, old, want bool
	}{
		{"127.0.0.1", true, false, true}, {"wrong.invalid", true, false, false}, {"127.0.0.1", false, false, false}, {"127.0.0.1", true, true, false},
	} {
		a, b := net.Pipe()
		cfg := tls13()
		cfg.Certificates = srv.TLS.Certificates
		if tc.old {
			cfg.MinVersion = tls.VersionTLS12
			cfg.MaxVersion = tls.VersionTLS12
		}
		done := make(chan error, 1)
		go func() { done <- tls.Server(a, cfg).Handshake(); a.Close() }()
		e := &endpoint{config: tls13(), timeout: 2 * time.Second}
		e.config.ServerName = tc.name
		if tc.trusted {
			e.config.RootCAs = roots
		} else {
			e.config.RootCAs = x509.NewCertPool()
		}
		conn, err := e.handshake(t.Context(), b)
		b.Close()
		serverErr := <-done
		if (err == nil) != tc.want || (tc.want && (serverErr != nil || conn.ConnectionState().Version != tls.VersionTLS13)) {
			t.Fatalf("%+v client=%v server=%v", tc, err, serverErr)
		}
	}
}

func TestSilentPeerReleasesHandshake(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		a, b := net.Pipe()
		ctx, cancel := context.WithCancel(t.Context())
		want := context.DeadlineExceeded
		if cancelled {
			cancel()
			want = context.Canceled
		}
		e := &endpoint{config: tls13(), timeout: 30 * time.Millisecond, server: true}
		_, err := e.handshake(ctx, a)
		cancel()
		a.Close()
		b.Close()
		if !errors.Is(err, want) {
			t.Fatalf("got %v want %v", err, want)
		}
	}
}
