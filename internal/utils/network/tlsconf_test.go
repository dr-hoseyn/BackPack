package network

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// writeTestPair puts a throwaway self-signed certificate on disk.
func writeTestPair(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "backpack-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		DNSNames:     []string{"nothing.invalid"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certFile = filepath.Join(dir, "t.crt")
	keyFile = filepath.Join(dir, "t.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestWSSMuxTLSKeepsActiveCarriersDuringAnExternalCertificateRotation(t *testing.T) {
	certFile, keyFile := writeTestPair(t, t.TempDir())
	newCertFile, newKeyFile := writeTestPair(t, t.TempDir())
	loadPair := func(cert, key string) tls.Certificate {
		t.Helper()
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			t.Fatal(err)
		}
		return pair
	}
	original, replacement := loadPair(certFile, keyFile), loadPair(newCertFile, newKeyFile)

	// A certificate copied with preserved timestamps can even have the same size.
	oldPEM, err := os.ReadFile(certFile)
	if err != nil {
		t.Fatal(err)
	}
	newPEM, err := os.ReadFile(newCertFile)
	if err != nil {
		t.Fatal(err)
	}
	size := max(len(oldPEM), len(newPEM))
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	for path, body := range map[string][]byte{certFile: oldPEM, newCertFile: newPEM} {
		if err := os.WriteFile(path, append(body, bytes.Repeat([]byte{'\n'}, size-len(body))...), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chtimes(newKeyFile, stamp, stamp); err != nil {
		t.Fatal(err)
	}

	cfg, err := ServerTLSConfig(TLSSettings{CertFile: certFile, KeyFile: keyFile}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	upgrader := websocket.Upgrader{Subprotocols: []string{WSMuxBinaryProtocol}}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil || conn.WriteMessage(kind, data) != nil {
				return
			}
		}
	}))
	srv.Listener = tls.NewListener(srv.Listener, cfg)
	srv.Start()
	defer srv.Close()

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(oldPEM)
	roots.AppendCertsFromPEM(newPEM)
	dialer := websocket.Dialer{Subprotocols: []string{WSMuxBinaryProtocol}, HandshakeTimeout: time.Second,
		TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "nothing.invalid", MinVersion: tls.VersionTLS12}}
	dial := func(want tls.Certificate) *websocket.Conn {
		t.Helper()
		conn, _, err := dialer.DialContext(t.Context(), "wss://"+strings.TrimPrefix(srv.URL, "http://")+"/tunnel", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		peer := conn.NetConn().(*tls.Conn).ConnectionState().PeerCertificates[0]
		if !bytes.Equal(peer.Raw, want.Certificate[0]) {
			t.Errorf("new TLS handshake received a different certificate")
		}
		return conn
	}
	active := dial(original)
	if err := os.Rename(newCertFile, certFile); err != nil {
		t.Fatal(err)
	}
	dial(original).Close() // cert and key are temporarily from different pairs
	if err := os.Rename(newKeyFile, keyFile); err != nil {
		t.Fatal(err)
	}
	dial(replacement).Close()

	payload := []byte("active carrier")
	_ = active.SetReadDeadline(time.Now().Add(time.Second))
	_ = active.SetWriteDeadline(time.Now().Add(time.Second))
	if err := active.WriteMessage(websocket.BinaryMessage, payload); err != nil {
		t.Fatal(err)
	}
	if kind, got, err := active.ReadMessage(); err != nil || kind != websocket.BinaryMessage || !bytes.Equal(got, payload) {
		t.Fatalf("established carrier did not survive certificate rotation: %q, %v", got, err)
	}
}

// A panel behind Let's Encrypt still answers when Let's Encrypt cannot issue.
//
// autocert fails the handshake when it has no certificate for the name, so
// every reason issuance can fail — a domain that does not resolve yet, a
// blocked port 80, a contact address the CA rejects, no route to the CA at all
// — used to end with the panel refusing every browser, including the one the
// operator would have fixed it from.
func TestTheACMEPathFallsBackToTheSelfSignedCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := writeTestPair(t, dir)

	cfg, err := HTTPSConfig(TLSSettings{
		ACMEDomain:       "nothing.invalid",
		ACMECacheDir:     filepath.Join(dir, "acme"),
		FallbackCertFile: certFile,
		FallbackKeyFile:  keyFile,
	}, func(string, ...any) {})
	if err != nil {
		t.Fatalf("HTTPSConfig: %v", err)
	}

	// No CA is reachable from a test, so issuance fails; the handshake must
	// still be answerable.
	got, err := cfg.GetCertificate(&tls.ClientHelloInfo{
		ServerName:        "nothing.invalid",
		SupportedVersions: []uint16{tls.VersionTLS13},
		CipherSuites:      []uint16{tls.TLS_AES_128_GCM_SHA256},
	})
	if err != nil {
		t.Fatalf("with a fallback configured the handshake still failed: %v", err)
	}
	if got == nil || len(got.Certificate) == 0 {
		t.Fatal("no certificate was returned")
	}

	// And without one, the old behaviour stands: nothing to serve, so the
	// caller learns that rather than being handed something wrong.
	bare, err := HTTPSConfig(TLSSettings{
		ACMEDomain:   "nothing.invalid",
		ACMECacheDir: filepath.Join(dir, "acme2"),
	}, func(string, ...any) {})
	if err != nil {
		t.Fatalf("HTTPSConfig: %v", err)
	}
	if _, err := bare.GetCertificate(&tls.ClientHelloInfo{
		ServerName:        "nothing.invalid",
		SupportedVersions: []uint16{tls.VersionTLS13},
		CipherSuites:      []uint16{tls.TLS_AES_128_GCM_SHA256},
	}); err == nil {
		t.Error("with no fallback the handshake unexpectedly succeeded")
	}
}
