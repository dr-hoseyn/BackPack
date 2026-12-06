package manage

import (
	"maps"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
)

func TestIPv6HealthFailoverSurvivesConfigRoundTrip(t *testing.T) {
	s := TunnelSpec{
		Name: "dualstack", Role: "client", Transport: "tcpmux", Token: "test",
		RemoteAddr: "192.0.2.1:443", FallbackAddrs: []string{"[2001:db8::1]:443"},
		LoadBalance: true,
	}
	if err := setHealthFailover(&s, true); err != nil {
		t.Fatal(err)
	}
	if s.LoadBalance || !s.HealthFailover {
		t.Fatal("health failover must replace load balancing")
	}
	rendered := s.Render()
	if !strings.Contains(rendered, "health_failover = true") {
		t.Fatal("rendered config does not enable health failover")
	}
	var cfg config.Config
	if _, err := toml.Decode(rendered, &cfg); err != nil {
		t.Fatal(err)
	}
	if !cfg.Client.HealthFailover || cfg.Client.LoadBalance ||
		cfg.Client.RemoteAddr != s.RemoteAddr || len(cfg.Client.FallbackAddrs) != 1 ||
		cfg.Client.FallbackAddrs[0] != s.FallbackAddrs[0] {
		t.Fatalf("lost dual-stack failover settings: %+v", cfg.Client)
	}
}

func TestHealthFailoverRequiresClientWithBackup(t *testing.T) {
	for _, s := range []TunnelSpec{{Role: "server"}, {Role: "client"}} {
		if err := setHealthFailover(&s, true); err == nil {
			t.Fatalf("enabled failover without a usable client backup: %+v", s)
		}
	}
	s := TunnelSpec{Role: "client", HealthFailover: true}
	if err := setHealthFailover(&s, false); err != nil || s.HealthFailover {
		t.Fatalf("cannot disable failover after removing backups: %v", err)
	}
}

func TestHealthFailoverRejectsICMPOnlyCarriersWithoutChangingTheSpec(t *testing.T) {
	for _, tr := range []string{"kcp", "quic", "xdi", "pck", "spoof"} {
		s := TunnelSpec{Role: "client", Transport: tr, RemoteAddr: "192.0.2.1:443", FallbackAddrs: []string{"192.0.2.2:443"}}
		if err := setHealthFailover(&s, true); err == nil || s.HealthFailover || len(s.FallbackAddrs) != 1 {
			t.Fatalf("enabled ICMP-only disruptive switching for %s: %v", tr, err)
		}
	}
	// Raw UDP forwarding uses TCP signaling and can verify its control port.
	s := TunnelSpec{Role: "client", Transport: "udp", RemoteAddr: "192.0.2.1:443", FallbackAddrs: []string{"192.0.2.2:443"}}
	if err := setHealthFailover(&s, true); err != nil || !s.HealthFailover {
		t.Fatalf("raw UDP TCP control health was rejected: %v", err)
	}
}

func TestHealthFailoverCanBeEnabledWithATCPFallback(t *testing.T) {
	s := TunnelSpec{
		Role: "client", Transport: "kcp", RemoteAddr: "192.0.2.1:443",
		FallbackAddrs: []string{"192.0.2.2:443"}, FallbackTransports: []string{"quic"},
	}
	if err := setHealthFailover(&s, true); err == nil || s.HealthFailover {
		t.Fatal("enabled health scoring on a datagram-only chain")
	}
	s.FallbackTransports = append(s.FallbackTransports, "wssmux")
	if err := setHealthFailover(&s, true); err != nil || !s.HealthFailover {
		t.Fatalf("could not enable health scoring for the TCP fallback: %v", err)
	}
}

func TestHealthFailoverFromSetupLinkIncludesFallbackCarriers(t *testing.T) {
	link := ShareLink{
		Tr: "kcp", Port: "443", Hosts: []string{"192.0.2.2"},
		Fallbacks: []string{"quic"},
	}
	if s := reverseClientFromLink(link, "192.0.2.1"); s.HealthFailover {
		t.Fatal("setup enabled scoring for a datagram-only chain")
	}
	link.Fallbacks = append(link.Fallbacks, "wssmux")
	if s := reverseClientFromLink(link, "192.0.2.1"); !s.HealthFailover {
		t.Fatal("setup did not enable scoring for a TCP fallback")
	}
}

func TestAddressFailoverEditsUseTheSharedSafeApply(t *testing.T) {
	previous := LoadSpec
	defer func() { LoadSpec = previous }()
	LoadSpec = func(string) (TunnelSpec, error) {
		return TunnelSpec{Role: "client", RemoteAddr: "192.0.2.1:443", FallbackAddrs: []string{"[2001:db8::1]:443"}, HealthFailover: true, LoadBalance: true}, nil
	}
	called := false
	if err := SetFallbackAddrs("test", nil, func(s TunnelSpec) error {
		called = true
		if s.HealthFailover || s.LoadBalance || len(s.FallbackAddrs) != 0 {
			t.Fatalf("removed backups left automatic switching enabled: %+v", s)
		}
		return nil
	}); err != nil || !called {
		t.Fatalf("backup edit did not use safe apply: called=%v err=%v", called, err)
	}
	LoadSpec = func(string) (TunnelSpec, error) {
		return TunnelSpec{Role: "client", RemoteAddr: "192.0.2.1:443", FallbackAddrs: []string{"192.0.2.1"}}, nil
	}
	if err := SetHealthFailover("test", true, func(TunnelSpec) error {
		t.Fatal("primary duplicated as a backup was applied")
		return nil
	}); err == nil {
		t.Fatal("enabled automatic failover with no distinct backup")
	}
}

func TestWSMuxAddressEditsKeepOnlyConfiguredOverrides(t *testing.T) {
	const primary = "primary.example:443"
	const backup = "backup.example:443"
	const spare = "spare.example:443"
	base := TunnelSpec{
		Role: "client", Transport: "wssmux", Token: "test-private-token",
		RemoteAddr: primary, FallbackAddrs: []string{backup, spare},
		WSSMuxRoutes: map[string]config.WSSMuxRoute{
			primary: {EdgeIP: "192.0.2.1", ServerName: "first.example"},
			backup:  {EdgeIP: "192.0.2.2", ServerName: "second.example"},
			spare:   {EdgeIP: "192.0.2.3"},
		},
	}
	original := maps.Clone(base.WSSMuxRoutes)
	load := LoadSpec
	t.Cleanup(func() { LoadSpec = load })
	LoadSpec = func(string) (TunnelSpec, error) { return base, nil }

	check := func(t *testing.T, got TunnelSpec, wantPrimary string, keep ...string) {
		t.Helper()
		want := make(map[string]config.WSSMuxRoute, len(keep))
		for _, addr := range keep {
			want[addr] = original[addr]
		}
		if got.RemoteAddr != wantPrimary || !maps.Equal(got.WSSMuxRoutes, want) {
			t.Errorf("edited primary %q and overrides %+v, want %q and %+v", got.RemoteAddr, got.WSSMuxRoutes, wantPrimary, want)
		}
		if err := got.ValidateEdit(); err != nil {
			t.Errorf("edited addresses are unusable: %v", err)
		}
		if !maps.Equal(base.WSSMuxRoutes, original) {
			t.Error("edit mutated the loaded route overrides")
		}
	}
	t.Run("terminal removes a backup", func(t *testing.T) {
		err := SetFallbackAddrs("test", []string{"BACKUP.example"}, func(s TunnelSpec) error {
			check(t, s, primary, primary, backup)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("terminal replaces the primary", func(t *testing.T) {
		err := EditTunnel("test", "new.example", "", nil, func(s TunnelSpec) error {
			check(t, s, "new.example:443", backup, spare)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("terminal keeps overrides after changing primary host case", func(t *testing.T) {
		const host = "PRIMARY.example"
		addr := host + ":443"
		err := EditTunnel("test", host, "", nil, func(s TunnelSpec) error {
			want := maps.Clone(original)
			delete(want, primary)
			want[addr] = original[primary]
			if s.RemoteAddr != addr || !maps.Equal(s.WSSMuxRoutes, want) {
				t.Fatalf("edited primary %q has overrides %+v, want %+v", s.RemoteAddr, s.WSSMuxRoutes, want)
			}
			return s.ValidateEdit()
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("panel swaps the primary and removes a backup", func(t *testing.T) {
		got, err := tunnelEditSpec("test", TunnelEdit{
			ServerAddr: "backup.example",
			Conn:       &ConnTune{FallbackAddrs: "PRIMARY.example"},
		})
		if err != nil {
			t.Fatal(err)
		}
		check(t, got, backup, primary, backup)
	})
	t.Run("panel leaves routes alone for an unrelated edit", func(t *testing.T) {
		got, err := tunnelEditSpec("test", TunnelEdit{Limits: &TunnelLimits{MaxConnections: 10}})
		if err != nil {
			t.Fatal(err)
		}
		check(t, got, primary, primary, backup, spare)
	})
}
