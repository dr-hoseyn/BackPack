package config

import (
	"bytes"
	"slices"
	"testing"

	"github.com/BurntSushi/toml"
)

func FuzzReverseConfigTOMLRoundTrip(f *testing.F) {
	f.Add(`[client]
remote_addr = "[::1]:8000"
transport = "wssmux"
fallback_transports = ["tcp", "quic"]
fallback_dwell = 12`)
	f.Add(`[server]
bind_addr = "127.0.0.1:8000"
transport = "tcp"
token = "test-token"`)
	f.Add(`[client]
transport = 42`)

	f.Fuzz(func(t *testing.T, data string) {
		var original Config
		if _, err := toml.Decode(data, &original); err != nil {
			return
		}
		// Encode only the reverse connection fields this invariant covers.
		// Other configuration sections can carry engine-specific data.
		wire := map[string]any{
			"server": map[string]any{
				"bind_addr":           original.Server.BindAddr,
				"transport":           original.Server.Transport,
				"token":               original.Server.Token,
				"fallback_transports": original.Server.FallbackTransports,
				"fallback_dwell":      original.Server.FallbackDwell,
			},
			"client": map[string]any{
				"remote_addr":         original.Client.RemoteAddr,
				"transport":           original.Client.Transport,
				"token":               original.Client.Token,
				"fallback_transports": original.Client.FallbackTransports,
				"fallback_dwell":      original.Client.FallbackDwell,
			},
		}
		var encoded bytes.Buffer
		if err := toml.NewEncoder(&encoded).Encode(wire); err != nil {
			t.Fatal(err)
		}
		var reloaded Config
		if _, err := toml.Decode(encoded.String(), &reloaded); err != nil {
			t.Fatal(err)
		}
		if reloaded.Server.BindAddr != original.Server.BindAddr ||
			reloaded.Server.Transport != original.Server.Transport ||
			reloaded.Server.Token != original.Server.Token ||
			reloaded.Server.FallbackDwell != original.Server.FallbackDwell ||
			!slices.Equal(reloaded.Server.FallbackTransports, original.Server.FallbackTransports) ||
			reloaded.Client.RemoteAddr != original.Client.RemoteAddr ||
			reloaded.Client.Transport != original.Client.Transport ||
			reloaded.Client.Token != original.Client.Token ||
			reloaded.Client.FallbackDwell != original.Client.FallbackDwell ||
			!slices.Equal(reloaded.Client.FallbackTransports, original.Client.FallbackTransports) {
			t.Fatal("reverse connection settings changed on TOML round trip")
		}
	})
}
