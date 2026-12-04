package tunnelspec

import (
	"errors"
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

func TestWSSMuxRouteOverridesAreCheckedBeforeSettingsApply(t *testing.T) {
	const backup = "backup.example:443"
	base := Spec{
		Role: "client", Transport: "wssmux", RemoteAddr: "primary.example:443", Token: "test-private-token",
		FallbackAddrs: []string{"BACKUP.example"},
		WSSMuxRoutes:  map[string]config.WSSMuxRoute{backup: {EdgeIP: "2001:db8::9", ServerName: "origin.example"}},
	}
	before := []byte(base.Render())
	if err := base.ValidateEdit(); err != nil {
		t.Fatal(err)
	}
	if _, err := PreviewChange(before, before); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name string
		edit func(*Spec)
		want string
	}{
		{
			name: "removed endpoint",
			edit: func(s *Spec) { s.FallbackAddrs = nil },
			want: "must match remote_addr",
		},
		{
			name: "empty override for a missing endpoint",
			edit: func(s *Spec) { s.WSSMuxRoutes["unused.example:443"] = config.WSSMuxRoute{} },
			want: "must match remote_addr",
		},
		{
			name: "invalid edge",
			edit: func(s *Spec) { s.WSSMuxRoutes[backup] = config.WSSMuxRoute{EdgeIP: "edge.example"} },
			want: "literal edge_ip",
		},
		{
			name: "invalid TLS name",
			edit: func(s *Spec) { s.WSSMuxRoutes[backup] = config.WSSMuxRoute{ServerName: "https://origin.example"} },
			want: "TLS hostname",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			edited := base
			edited.WSSMuxRoutes = maps.Clone(base.WSSMuxRoutes)
			tt.edit(&edited)
			after := []byte(edited.Render())
			if err := edited.ValidateEdit(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("structured validation = %v, want %q", err, tt.want)
			}
			if _, err := PreviewChange(before, after); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("raw preview = %v, want %q", err, tt.want)
			}
			if _, err := PreviewChange(after, before); err != nil {
				t.Errorf("repairing an invalid override was rejected: %v", err)
			}
			tx := editTransaction{
				read:   func() ([]byte, error) { return before, nil },
				active: func() bool { return false },
				prepare: func() error {
					return errors.New("invalid candidate reached resource preparation")
				},
			}
			if err := tx.apply(after, "edit", ""); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("raw apply = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestWSMuxSessionCeilingsAreCheckedBeforeSettingsApply(t *testing.T) {
	const belowPool = "wsmux_max_sessions must be at least connection_pool"
	for _, tt := range []struct {
		name, role, transport, want string
		pool, limit                 int
	}{
		{name: "explicit client pool", role: "client", transport: "wssmux", pool: 8, limit: 4, want: belowPool},
		{name: "default client pool", role: "client", transport: "wssmux", limit: 16, want: belowPool},
		{name: "default pool fits", role: "client", transport: "wssmux", limit: 32},
		{name: "TCP forward default fits", role: "client", transport: "tcpfwd", limit: 2},
		{name: "disabled client limit", role: "client", transport: "wssmux", pool: 8},
		{name: "out of range client limit", role: "client", transport: "wssmux", limit: 65537, want: "must be between 0 and 65536"},
		{name: "negative client limit", role: "client", transport: "wssmux", limit: -1, want: "must be between 0 and 65536"},
		{name: "out of range server limit", role: "server", transport: "wssmux", limit: 65537, want: "must be between 0 and 65536"},
		{name: "negative server limit", role: "server", transport: "wssmux", limit: -1, want: "must be between 0 and 65536"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := Spec{Role: tt.role, Transport: tt.transport, Token: "test-private-token", ConnectionPool: tt.pool}
			limitKey := "wsmux_max_sessions"
			if tt.role == "client" {
				spec.RemoteAddr = "primary.example:443"
			} else {
				limitKey = "wssmux_max_sessions"
				spec.BindAddr = "127.0.0.1:443"
			}
			before := []byte(spec.Render())
			body := string(before)
			if tt.role == "client" && tt.pool == 0 {
				body = strings.Replace(body, "connection_pool = 0\n", "", 1)
			}
			after := []byte(fmt.Sprintf("%s\n%s = %d\n", body, limitKey, tt.limit))
			if tt.role == "client" {
				spec.WSMuxMaxSessions = tt.limit
			} else {
				spec.WSSMuxMaxSessions = tt.limit
			}
			check := func(action string, err error) {
				t.Helper()
				if tt.want == "" {
					if err != nil {
						t.Errorf("%s refused a usable ceiling: %v", action, err)
					}
					return
				}
				if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Errorf("%s = %v, want %q", action, err, tt.want)
				}
			}
			check("structured validation", spec.ValidateEdit())
			_, err := PreviewChange(before, after)
			check("raw preview", err)
			if tt.want != "" {
				tx := editTransaction{
					read:   func() ([]byte, error) { return before, nil },
					active: func() bool { return false },
					prepare: func() error {
						return errors.New("invalid candidate reached resource preparation")
					},
				}
				check("raw apply", tx.apply(after, "edit", ""))
			}
		})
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
			_, writeErr := fmt.Fprintf(f, "[%s]\n%s = %q\ntransport = %q\ntoken = %q\nhalf_close_timeout = 90\n", role, addrKey, "127.0.0.1:443", "wssmux", "test-private-token")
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
			before := []byte(spec.Render())
			spec.HalfCloseTimeout = -1
			after := []byte(spec.Render())
			check := func(stage string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "half_close_timeout") {
					t.Errorf("%s returned %v, want a half_close_timeout error", stage, err)
				}
			}
			check("edit validation", spec.ValidateEdit())
			_, err = PreviewChange(before, after)
			check("preview", err)
			check("prepare apply", prepareEditResources("half-close-edit", after))
		})
	}
}
