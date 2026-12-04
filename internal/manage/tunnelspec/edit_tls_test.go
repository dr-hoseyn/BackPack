package tunnelspec

import (
	"crypto/tls"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/backpack/backpack/internal/app"
)

func TestPrepareEditResourcesCreatesManagedCertificatesForTLSCarriers(t *testing.T) {
	for _, tt := range []struct {
		name      string
		transport string
		fallback  string
		wantCert  bool
	}{
		{name: "TLS", transport: "tls", wantCert: true},
		{name: "gRPC", transport: "grpc", wantCert: true},
		{name: "WSS", transport: "wss", wantCert: true},
		{name: "WSSMux", transport: "wssmux", wantCert: true},
		{name: "TLS fallback", transport: "tcp", fallback: "tls", wantCert: true},
		{name: "gRPC fallback", transport: "tcp", fallback: "grpc", wantCert: true},
		{name: "WSSMux fallback", transport: "tcp", fallback: "wssmux", wantCert: true},
		{name: "plain TCP", transport: "tcp"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			name := "edit-tls-" + filepath.Base(filepath.Dir(t.TempDir()))
			cert := app.ConfigDir + "/certs/" + name + ".crt"
			key := app.ConfigDir + "/certs/" + name + ".key"
			t.Cleanup(func() {
				_ = os.Remove(cert)
				_ = os.Remove(key)
			})

			var body strings.Builder
			fmt.Fprintf(&body, "[server]\nbind_addr = %q\ntransport = %q\ntoken = %q\ntls_cert = %q\ntls_key = %q\n",
				"127.0.0.1:443", tt.transport, "test-private-token", cert, key)
			if tt.fallback != "" {
				fmt.Fprintf(&body, "fallback_transports = [%q]\n", tt.fallback)
			}
			if err := prepareEditResources(name, []byte(body.String())); err != nil {
				t.Fatal(err)
			}
			if tt.wantCert {
				if _, err := tls.LoadX509KeyPair(cert, key); err != nil {
					t.Fatalf("managed certificate was not prepared: %v", err)
				}
			} else {
				for _, path := range []string{cert, key} {
					if _, err := os.Stat(path); !os.IsNotExist(err) {
						t.Errorf("plain TCP created a certificate file or returned an unexpected error: %v", err)
					}
				}
			}
		})
	}
}
