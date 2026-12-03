package tunnelspec

import (
	"os"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/app"
)

func TestWSMuxFallbackSessionLimitsSurviveConfigEdits(t *testing.T) {
	withTempConfigDir(t)
	tests := []struct {
		name, input string
		server      bool
		clientLimit int
		serverLimit int
	}{
		{
			name: "wssmux-client-fallback",
			input: `[client]
remote_addr = "example.com:443"
transport = "tcp"
fallback_transports = ["wssmux"]
connection_pool = 4
wsmux_max_sessions = 8
`,
			clientLimit: 8,
		},
		{
			name: "wsmux-client-fallback",
			input: `[client]
remote_addr = "example.com:443"
transport = "tcp"
fallback_transports = ["wsmux"]
connection_pool = 4
wsmux_max_sessions = 8
`,
			clientLimit: 8,
		},
		{
			name: "wssmux-server-fallback",
			input: `[server]
bind_addr = "127.0.0.1:443"
transport = "wss"
fallback_transports = ["wssmux"]
wssmux_max_sessions = 8
`,
			server: true, serverLimit: 8,
		},
		{
			name: "unused-server-limit",
			input: `[server]
bind_addr = "127.0.0.1:443"
transport = "tcp"
fallback_transports = ["wsmux"]
wssmux_max_sessions = 8
`,
			server: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.WriteFile(app.ConfigPath(tt.name), []byte(tt.input), 0o600); err != nil {
				t.Fatal(err)
			}
			load := loadClient
			if tt.server {
				load = LoadServer
			}
			spec, err := load(tt.name)
			if err != nil {
				t.Fatal(err)
			}
			spec.KeepAlive = 60
			var edited config.Config
			if _, err := toml.Decode(spec.Render(), &edited); err != nil {
				t.Fatal(err)
			}
			if edited.Client.WSMuxMaxSessions != tt.clientLimit || edited.Server.WSSMuxMaxSessions != tt.serverLimit {
				t.Fatalf("edited client/server limits = %d/%d, want %d/%d",
					edited.Client.WSMuxMaxSessions, edited.Server.WSSMuxMaxSessions, tt.clientLimit, tt.serverLimit)
			}
			if tt.clientLimit > 0 {
				ApplyPreset(&spec, PresetThroughput)
				if spec.ConnectionPool != tt.clientLimit || spec.WSMuxMaxSessions != tt.clientLimit {
					t.Fatalf("throughput preset set pool %d and ceiling %d, want both at %d",
						spec.ConnectionPool, spec.WSMuxMaxSessions, tt.clientLimit)
				}
				ApplyPreset(&spec, PresetBalance)
				if spec.ConnectionPool != 4 {
					t.Fatalf("balance preset pool = %d, want 4 under the fallback ceiling", spec.ConnectionPool)
				}
			}
		})
	}
}
