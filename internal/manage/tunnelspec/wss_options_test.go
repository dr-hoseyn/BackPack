package tunnelspec

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/app"
)

func TestWSSClientTrustSurvivesAnUnrelatedEdit(t *testing.T) {
	s := Spec{Role: "client", Transport: "wssmux", RemoteAddr: "example.com:443", Token: "token", ConnectionPool: 8,
		WSSCAFile: "/private/my CA.pem", WSSServerName: "origin.example.com", WSSAllowLegacyServer: true, WSSHTTP11Only: true, WSMuxMaxSessions: 16,
		WSSMuxRoutes: map[string]config.WSSMuxRoute{
			"example.com:443":   {EdgeIP: "192.0.2.9", ServerName: "origin.example.com"},
			"[2001:db8::8]:443": {EdgeIP: "2001:db8::9"},
		}}
	if err := os.MkdirAll(app.ConfigDir, 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(app.ConfigDir, "wss-options-*.toml")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(s.Render()); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()
	loaded, err := loadClient(strings.TrimSuffix(filepath.Base(f.Name()), ".toml"))
	if err != nil {
		t.Fatal(err)
	}
	loaded.KeepAlive = 60
	var cfg config.Config
	if _, err = toml.Decode(loaded.Render(), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Client.WSSCAFile != s.WSSCAFile || cfg.Client.WSSServerName != s.WSSServerName || !cfg.Client.WSSAllowLegacyServer || !cfg.Client.WSSHTTP11Only || cfg.Client.WSMuxMaxSessions != 16 {
		t.Fatal("editing discarded client trust or session ceiling")
	}
	if !maps.Equal(cfg.Client.WSSMuxRoutes, s.WSSMuxRoutes) {
		t.Fatalf("editing changed the WSSMux route mappings: %+v", cfg.Client.WSSMuxRoutes)
	}
}

func TestWSSMuxServerPhysicalLimitRendersAndDecodes(t *testing.T) {
	spec := Spec{Role: "server", Transport: "wssmux", MuxCon: 512, WSSMuxMaxSessions: 80}
	var cfg config.Config
	if _, err := toml.Decode(spec.Render(), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Server.WSSMuxMaxSessions != 80 || cfg.Server.MuxCon != 512 {
		t.Fatalf("render lost physical or per-session stream capacity: %+v", cfg.Server)
	}
}

func TestWSMuxPresetsRespectTheClientSessionCeiling(t *testing.T) {
	for _, transport := range []string{"wsmux", "wssmux"} {
		for _, tc := range []struct {
			name, preset string
			ceiling      int
			pool         int
		}{
			{name: "balance", preset: PresetBalance, ceiling: 2, pool: 2},
			{name: "turbo", preset: PresetTurbo, ceiling: 8, pool: 8},
			{name: "aggressive", preset: PresetAggressive, ceiling: 16, pool: 16},
			{name: "throughput", preset: PresetThroughput, ceiling: 8, pool: 8},
			{name: "higher ceiling", preset: PresetThroughput, ceiling: 80, pool: 64},
			{name: "automatic ceiling", preset: PresetThroughput, pool: 64},
		} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				spec := Spec{Role: "client", Transport: transport, RemoteAddr: "example.com:443",
					ConnectionPool: 1, WSMuxMaxSessions: tc.ceiling}
				ApplyPreset(&spec, tc.preset)

				var cfg config.Config
				if _, err := toml.Decode(spec.Render(), &cfg); err != nil {
					t.Fatal(err)
				}
				got := cfg.Client
				if got.ConnectionPool != tc.pool || got.WSMuxMaxSessions != tc.ceiling {
					t.Fatalf("rendered pool %d with ceiling %d, want %d with ceiling %d",
						got.ConnectionPool, got.WSMuxMaxSessions, tc.pool, tc.ceiling)
				}
			})
		}
	}
}
