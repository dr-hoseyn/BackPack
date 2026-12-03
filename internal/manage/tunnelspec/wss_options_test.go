package tunnelspec

import (
	"fmt"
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

func TestHalfCloseTimeoutSurvivesAnUnrelatedEdit(t *testing.T) {
	if err := os.MkdirAll(app.ConfigDir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"server", "client"} {
		t.Run(role, func(t *testing.T) {
			f, err := os.CreateTemp(app.ConfigDir, "half-close-edit-*.toml")
			if err != nil {
				t.Fatal(err)
			}
			defer os.Remove(f.Name())
			addrKey := "bind_addr"
			if role == "client" {
				addrKey = "remote_addr"
			}
			_, writeErr := fmt.Fprintf(f, "[%s]\n%s = %q\ntransport = %q\nhalf_close_timeout = 90\n", role, addrKey, "127.0.0.1:443", "wssmux")
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if writeErr != nil {
				t.Fatal(writeErr)
			}
			name := strings.TrimSuffix(filepath.Base(f.Name()), ".toml")
			spec, err := Load(name)
			if err != nil {
				t.Fatal(err)
			}
			spec.KeepAlive = 60
			var cfg config.Config
			if _, err := toml.Decode(spec.Render(), &cfg); err != nil {
				t.Fatal(err)
			}
			got := cfg.Server.HalfCloseTimeout
			if role == "client" {
				got = cfg.Client.HalfCloseTimeout
			}
			if got != 90 {
				t.Fatalf("ordinary edit changed half_close_timeout from 90 to %d", got)
			}
			spec.HalfCloseTimeout = 0
			if strings.Contains(spec.Render(), "half_close_timeout") {
				t.Fatal("an unset option added a redundant config key")
			}
		})
	}
}
