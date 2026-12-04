package tunnelspec

import (
	"os"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/app"
)

func TestWSSFallbackTLSSettingsSurviveAnUnrelatedEdit(t *testing.T) {
	withTempConfigDir(t)
	tests := []struct {
		name, input string
		load        func(string) (Spec, error)
		check       func(*testing.T, config.Config)
	}{
		{
			name: "wss-fallback-server",
			input: `[server]
bind_addr = "127.0.0.1:443"
transport = "tcp"
fallback_transports = ["wss", "wssmux"]
tls_cert = "/etc/tunnel/cert.pem"
tls_key = "/etc/tunnel/key.pem"
acme_domain = "origin.example.test"
acme_email = "ops@example.test"
simple_auth = true
`,
			load: LoadServer,
			check: func(t *testing.T, cfg config.Config) {
				t.Helper()
				s := cfg.Server
				if s.TLSCertFile != "/etc/tunnel/cert.pem" || s.TLSKeyFile != "/etc/tunnel/key.pem" ||
					s.ACMEDomain != "origin.example.test" || s.ACMEEmail != "ops@example.test" || !s.SimpleAuth {
					t.Fatal("editing discarded the fallback server's TLS settings")
				}
			},
		},
		{
			name: "wss-fallback-client",
			input: `[client]
remote_addr = "origin.example.test:443"
transport = "tcp"
fallback_transports = ["wss", "wssmux"]
edge_ip = "192.0.2.10"
wss_ca_file = "/etc/tunnel/ca.pem"
wss_server_name = "origin.example.test"
wss_allow_legacy_server = true
wss_http11_only = true
simple_auth = true
`,
			load: loadClient,
			check: func(t *testing.T, cfg config.Config) {
				t.Helper()
				c := cfg.Client
				if c.EdgeIP != "192.0.2.10" || c.WSSCAFile != "/etc/tunnel/ca.pem" ||
					c.WSSServerName != "origin.example.test" || !c.WSSAllowLegacyServer || !c.WSSHTTP11Only || !c.SimpleAuth {
					t.Fatal("editing discarded the fallback client's TLS or edge settings")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.WriteFile(app.ConfigPath(tt.name), []byte(tt.input), 0o600); err != nil {
				t.Fatal(err)
			}
			spec, err := tt.load(tt.name)
			if err != nil {
				t.Fatal(err)
			}
			spec.KeepAlive = 60
			var edited config.Config
			if _, err := toml.Decode(spec.Render(), &edited); err != nil {
				t.Fatal(err)
			}
			tt.check(t, edited)
		})
	}
}
