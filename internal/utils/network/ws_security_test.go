package network

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/gorilla/websocket"
	utls "github.com/refraction-networking/utls"
)

func trustTestWSS(t *testing.T, srv *httptest.Server) *WSSClientOptions {
	t.Helper()
	o := &WSSClientOptions{}
	if srv.TLS == nil {
		return o
	}
	o.CAFile = filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(o.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.TLS.Certificates[0].Certificate[0]}), 0600); err != nil {
		t.Fatal(err)
	}
	return o
}

func resetTestALPN(t *testing.T, key string) {
	t.Helper()
	clear := func() { wssALPN.forget(key, wssALPN.http11Until(key, time.Now())) }
	clear()
	t.Cleanup(clear)
}

func TestWSSCustomCAWaitHonorsDialContext(t *testing.T) {
	options := &WSSClientOptions{CAFile: "test-ca.pem"}
	// Model an in-progress load without depending on filesystem timing.
	options.once.Do(func() { options.rootsReady = make(chan struct{}) })
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := options.rootCAs(ctx)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("CA wait returned %v, want the dial deadline error", err)
		}
	case <-time.After(time.Second):
		close(options.rootsReady)
		t.Fatal("CA wait outlived the dial")
	}

	options.roots = x509.NewCertPool()
	close(options.rootsReady)
	if roots, err := options.rootCAs(t.Context()); err != nil || roots != options.roots {
		t.Fatalf("later dial could not use the CA snapshot: %v", err)
	}
}

func TestWSSHandshakeContextBoundsCertificateVerification(t *testing.T) {
	peer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer peer.Close()
	roots := x509.NewCertPool()
	roots.AddCert(peer.Certificate())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", peer.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	verifying := make(chan struct{})
	unblock := make(chan struct{})
	defer close(unblock)
	done := make(chan error, 1)
	go func() {
		_, err := uTLSClientConn(ctx, raw, "example.com", false, &utls.Config{
			ServerName: "example.com",
			RootCAs:    roots,
			VerifyConnection: func(utls.ConnectionState) error {
				close(verifying)
				<-unblock
				return nil
			},
		})
		done <- err
	}()
	select {
	case <-verifying:
	case err := <-done:
		t.Fatalf("TLS did not reach certificate verification: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("TLS did not reach certificate verification")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TLS returned %v, want cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("TLS waited for certificate verification after cancellation")
	}
}

func TestWSSBearerTokenRequiresVerifiedCertificate(t *testing.T) {
	var requests atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get("Authorization") != "Bearer private-test-token" {
			t.Error("missing bearer token")
		}
		c, err := up.Upgrade(w, r, nil)
		if err == nil {
			c.Close()
		}
	}))
	defer srv.Close()
	dial := func(o *WSSClientOptions) error {
		c, err := WebSocketDialer(context.Background(), nil, srv.Listener.Addr().String(), "", "/channel", time.Second, time.Second, true, "private-test-token", config.WSSMUX, true, 1, 0, 0, 0, o)
		if c != nil {
			c.Close()
		}
		return err
	}
	if err := dial(nil); err == nil {
		t.Fatal("untrusted certificate accepted")
	}
	if requests.Load() != 0 {
		t.Fatal("credential sent before authenticating TLS")
	}
	trusted := trustTestWSS(t, srv)
	if err := dial(trusted); err != nil {
		t.Fatalf("trusted private CA: %v", err)
	}
	wrong := trustTestWSS(t, srv)
	wrong.ServerName = "wrong.example"
	if err := dial(wrong); err == nil {
		t.Fatal("wrong hostname accepted")
	}
	if requests.Load() != 1 {
		t.Fatal("credential sent to wrong hostname")
	}
}

func TestWSSLegacyModeRequiresVerifiedTLS(t *testing.T) {
	var requests atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		c, e := up.Upgrade(w, r, nil)
		if e == nil {
			c.Close()
		}
	}))
	defer srv.Close()
	dial := func(o *WSSClientOptions) error {
		c, e := WebSocketDialer(context.Background(), nil, srv.Listener.Addr().String(), "", "/channel", time.Second, time.Second, true, "test-token", config.WSS, false, 1, 0, 0, 0, o)
		if c != nil {
			c.Close()
		}
		return e
	}
	if e := dial(&WSSClientOptions{AllowLegacyServer: true}); e == nil {
		t.Fatal("legacy mode bypassed TLS identity")
	}
	if requests.Load() != 0 {
		t.Fatal("HTTP sent before authenticating legacy server")
	}
	o := trustTestWSS(t, srv)
	o.AllowLegacyServer = true
	if e := dial(o); e != nil {
		t.Fatal(e)
	}
}

func TestWSSCachesH2FallbackWithoutChangingDirectOffer(t *testing.T) {
	var connections atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proof, e := WSSServerAnswer(r.TLS, "token")
		if e != nil {
			t.Error(e)
			return
		}
		c, e := up.Upgrade(w, r, http.Header{WSSServerProofHeader: {proof}})
		if e == nil {
			c.Close()
		}
	}))
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			connections.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "https://")
	key := addr + "\x00" + addr + "\x00"
	resetTestALPN(t, key)
	for i := 0; i < 2; i++ {
		c, e := WebSocketDialer(context.Background(), nil, addr, "", "/channel", time.Second, time.Second, true, "token", config.WSS, false, 1, 0, 0, 0)
		if e != nil {
			t.Fatal(e)
		}
		c.Close()
	}
	if n := connections.Load(); n != 3 {
		t.Fatalf("two upgrades used %d TLS connections, want 3", n)
	}
	var cache alpnCapabilityCache
	now := time.Now()
	cache.remember("peer", now)
	if cache.http11Until("peer", now).IsZero() || !cache.http11Until("other", now).IsZero() ||
		!cache.http11Until("peer", now.Add(wssALPNTTL)).IsZero() {
		t.Fatal("cache isolation/expiration")
	}
	for i := 0; i < wssALPNEntries+10; i++ {
		cache.remember(time.Unix(int64(i), 0).String(), now)
	}
	if len(cache.entries) > wssALPNEntries {
		t.Fatal("unbounded cache")
	}
}

func TestWSSALPNRefreshAtCapacityPreservesOtherRoutes(t *testing.T) {
	var cache alpnCapabilityCache
	now := time.Now()
	cache.remember("oldest", now)
	for i := 1; i < wssALPNEntries-1; i++ {
		cache.remember(time.Unix(int64(i), 0).String(), now.Add(time.Second))
	}
	cache.remember("active", now.Add(time.Second))
	later := now.Add(2 * time.Second)
	cache.remember("active", later)
	if got := cache.http11Until("active", later); !got.Equal(later.Add(wssALPNTTL)) {
		t.Fatalf("refreshed decision expires at %s", got)
	}
	if cache.http11Until("oldest", later).IsZero() {
		t.Fatal("refreshing an existing route evicted a valid decision")
	}

	cache.remember("new", later)
	if !cache.http11Until("oldest", later).IsZero() {
		t.Fatal("adding a new route at capacity kept the oldest decision")
	}
	if got := len(cache.entries); got != wssALPNEntries {
		t.Fatalf("cache has %d decisions, want %d", got, wssALPNEntries)
	}
}

func TestWSSMuxTLSFailureOnlyClearsTheALPNDecisionItUsed(t *testing.T) {
	for _, tt := range []struct {
		name       string
		stop       error
		refresh    bool
		keepCached bool
	}{
		{name: "canceled dial", stop: context.Canceled, keepCached: true},
		{name: "expired dial budget", stop: context.DeadlineExceeded, keepCached: true},
		{name: "refreshed decision", refresh: true, keepCached: true},
		{name: "TLS closed by peer"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			_ = ln.SetDeadline(time.Now().Add(2 * time.Second))
			addr := ln.Addr().String()
			key := addr + "\x00" + addr + "\x00"
			resetTestALPN(t, key)
			wssALPN.remember(key, time.Now().Add(-time.Minute))

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			timeout := 2 * time.Second
			if tt.stop == context.DeadlineExceeded {
				timeout = 200 * time.Millisecond
			}
			result := make(chan error, 1)
			go func() {
				conn, err := WebSocketDialer(ctx, nil, addr, "", "/tunnel", timeout, time.Second, true, "token", config.WSSMUX, false, 1, 0, 0, 0)
				if conn != nil {
					conn.Close()
				}
				result <- err
			}()
			peer, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			_ = peer.SetReadDeadline(time.Now().Add(time.Second))
			var hello [1]byte
			if _, err := io.ReadFull(peer, hello[:]); err != nil {
				t.Fatalf("no TLS handshake reached the peer: %v", err)
			}
			switch tt.stop {
			case context.Canceled:
				cancel()
			case nil:
				if tt.refresh {
					wssALPN.remember(key, time.Now())
				}
				peer.Close()
			}
			if err := <-result; err == nil || (tt.stop != nil && !errors.Is(err, tt.stop)) {
				t.Fatalf("TLS attempt returned %v, want failure %v", err, tt.stop)
			}
			if got := !wssALPN.http11Until(key, time.Now()).IsZero(); got != tt.keepCached {
				t.Fatalf("cached ALPN decision present = %t, want %t", got, tt.keepCached)
			}
		})
	}
}

func TestWSSUnprovenPeerCannotPopulateALPNCache(t *testing.T) {
	var requests atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		c, e := up.Upgrade(w, r, nil)
		if e == nil {
			c.Close()
		}
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	addr := srv.Listener.Addr().String()
	key := addr + "\x00" + addr + "\x00"
	resetTestALPN(t, key)
	c, e := WebSocketDialer(context.Background(), nil, addr, "", "/channel", time.Second, time.Second, true, "secret-not-known-to-peer", config.WSS, false, 3, 0, 0, 0)
	if c != nil {
		c.Close()
	}
	if e == nil {
		t.Fatal("unproven peer accepted")
	}
	if requests.Load() != 1 {
		t.Fatal("same unproven peer was retried inside the dial attempt")
	}
	if !wssALPN.http11Until(key, time.Now()).IsZero() {
		t.Fatal("unauthenticated peer changed future ClientHello behavior")
	}
}

func TestWSSExplicitHTTP11ProfileSkipsH2Probe(t *testing.T) {
	var connections atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-User-Id") != "" || !strings.Contains(r.UserAgent(), "Chrome/133.") {
			t.Error("inconsistent HTTP identity")
		}
		proof, e := WSSServerAnswer(r.TLS, "token")
		if e != nil {
			t.Error(e)
			return
		}
		c, e := up.Upgrade(w, r, http.Header{WSSServerProofHeader: {proof}})
		if e == nil {
			c.Close()
		}
	}))
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			connections.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()
	for i := 0; i < 2; i++ {
		c, e := WebSocketDialer(context.Background(), nil, srv.Listener.Addr().String(), "", "/channel", time.Second, time.Second, true, "token", config.WSSMUX, false, 1, 0, 0, 0, &WSSClientOptions{HTTP11Only: true})
		if e != nil {
			t.Fatal(e)
		}
		c.Close()
	}
	if connections.Load() != 2 {
		t.Fatal("explicit WebSocket profile made an unnecessary h2 connection")
	}
}

func TestWSSMuxPerEndpointEdgeAndServerNameForDialAndProbe(t *testing.T) {
	const token = "private-route-test-token"
	var observed atomic.Int32
	up := websocket.Upgrader{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, port, _ := net.SplitHostPort(r.Host)
		if r.Host != net.JoinHostPort("example.com", port) || r.TLS.ServerName != "example.com" {
			t.Errorf("per-endpoint TLS/HTTP name lost: SNI=%q host=%q", r.TLS.ServerName, r.Host)
		}
		observed.Add(1)
		conn, err := up.Upgrade(w, r, http.Header{WSProbeAckHeader: {"1"}})
		if err == nil {
			defer conn.Close()
		}
	}))
	defer server.Close()
	host, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	// The logical hostname and fallback IP deliberately cannot reach the TLS fixture.
	endpoint := net.JoinHostPort("unroutable.invalid", port)
	trust := trustTestWSS(t, server)
	trust.ServerName = "wrong.example"
	trust.Routes = map[string]config.WSSMuxRoute{endpoint: {EdgeIP: host, ServerName: "example.com"}}
	conn, err := WebSocketDialer(t.Context(), nil, endpoint, "127.0.0.2", "/channel",
		time.Second, time.Second, true, token, config.WSSMUX, true, 1, 0, 0, 0, trust)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	WebSocketHealthProbe(nil, "127.0.0.2", token, config.WSSMUX, true, 0, trust)(t.Context(), endpoint, 1)
	if observed.Load() != 2 {
		t.Fatalf("expected dial and probe to reach the same custom edge, saw %d requests", observed.Load())
	}
}
