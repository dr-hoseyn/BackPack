package cmd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
)

func TestWSSMuxWorkerStatus(t *testing.T) {
	metrics.ClearPeer()
	defer metrics.ClearPeer()
	var w workerStatus
	var ctl engineControl
	check := func(data, want string) {
		t.Helper()
		if n, err := w.Write([]byte(data)); err != nil || n != len(data) {
			t.Fatalf("write: %d %v", n, err)
		}
		if got := metrics.SnapshotPeer(); got != want || ctl.Status().Connected != (want != "") {
			t.Fatalf("peer %q, want %q", got, want)
		}
	}
	check("LISTEN\nPE", "")
	check("ER 127.0.0.1:443", "")
	check("\nSTATUS 123\nPEER invalid\n", "127.0.0.1:443")
	check(strings.Repeat("x", 256), "127.0.0.1:443")
	check("DISCONNECTED\nPEER 127.0.0.1:0\n", "127.0.0.1:443")
	check("DISCONNECTED\nPEER [::1]:443\n", "[::1]:443")
	check("DISCONNECTED\n", "")
}

func nativeConfig() *config.Config {
	cfg := new(config.Config)
	cfg.Server.Transport = config.WSSMUX
	cfg.Server.BindAddr = ":8443"
	cfg.Server.Ports = []string{"8080-8081", "[::1]:8090=127.0.0.1:8089"}
	cfg.Server.Token = "test-only-private-token"
	cfg.Client.Transport = config.WSSMUX
	cfg.Client.RemoteAddr = "127.0.0.1:8443"
	cfg.Client.Token = cfg.Server.Token
	applyDefaults(cfg)
	return cfg
}

func TestWSSMuxDefaultRustPlan(t *testing.T) {
	cfg := nativeConfig()
	cfg.Server.MaxConnections = 512
	cfg.Server.WSSMuxMaxSessions = 8
	cfg.Server.MuxVersion = 2
	cfg.Server.ProxyProtocol = true
	cfg.Server.MaxReceiveBuffer = 16 << 20
	cfg.Server.MaxStreamBuffer = 8 << 20
	cfg.Server.SO_RCVBUF = 8 << 20
	plan, reason := planWSSMux(cfg, "server", dualStackAvailable)
	if plan == nil {
		t.Fatal(reason)
	}
	env, private, err := plan.inputs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	settings := strings.Join(env, "\n")
	for _, want := range []string{"W7_HUB=[::]:8443", "W7_MAP=[::]:8080=8080;[::]:8081=8081;[::1]:8090=127.0.0.1:8089", "W7_SESSIONS=8", "W7_LIMIT=512", "W7_PROXY=1", "W7_VERSION=2", "W7_RECV=16777216", "W7_STREAM=8388608"} {
		if !strings.Contains(settings, want) {
			t.Errorf("missing %s", want)
		}
	}
	if strings.Contains(settings, cfg.Server.Token) {
		t.Fatal("token in environment")
	}
	buf := bytes.NewReader(private)
	for i := range 3 {
		var n uint32
		if err := binary.Read(buf, binary.BigEndian, &n); err != nil || n < 1 || int(n) > buf.Len() {
			t.Fatalf("invalid field %d", i)
		}
		value := make([]byte, n)
		if _, err := buf.Read(value); err != nil {
			t.Fatal(err)
		}
		if i == 0 && string(value) != cfg.Server.Token {
			t.Fatal("token not supplied")
		}
	}
	if buf.Len() != 0 {
		t.Fatal("unexpected data in admin input")
	}
	client, reason := planWSSMux(cfg, "client", dualStackAvailable)
	if client == nil || client.probe == nil || client.probe.AllowLegacyServer {
		t.Fatalf("missing authenticated probe %q", reason)
	}
}

func dualStackAvailable() bool { return true }

func TestWSSMuxWildcardWithoutDualStack(t *testing.T) {
	cfg := nativeConfig()
	unavailable := func() bool { return false }
	cfg.Server.Ports = []string{"127.0.0.1:8080"}
	if p, _ := planWSSMux(cfg, "server", unavailable); p != nil {
		t.Fatal("wildcard hub could lose IPv4")
	}
	cfg.Server.BindAddr = "127.0.0.1:8443"
	if p, reason := planWSSMux(cfg, "server", unavailable); p == nil {
		t.Fatal(reason)
	}
	cfg.Server.Ports = []string{"127.0.0.1:8080", "8081-8082"}
	if p, _ := planWSSMux(cfg, "server", unavailable); p != nil {
		t.Fatal("wildcard forwarding range could lose IPv4")
	}
}

func TestWSSMuxRustBackupHubs(t *testing.T) {
	cfg := nativeConfig()
	cfg.Client.FallbackAddrs = []string{"backup.example:9443", "[::1]:8443"}
	check := func(want []rustHub) {
		t.Helper()
		p, reason := planWSSMux(cfg, "client", dualStackAvailable)
		if p == nil || len(p.hubs) != len(want) {
			t.Fatalf("unexpected hub plan: %s", reason)
		}
		for i, h := range want {
			p.selectHub(i)
			if p.addr != h.addr || p.probe.ServerName != h.name || !p.probe.HTTP11Only {
				t.Fatalf("hub %d: %s %s", i, p.addr, p.probe.ServerName)
			}
		}
	}
	check([]rustHub{{"127.0.0.1:8443", "127.0.0.1"}, {"backup.example:9443", "backup.example"}, {"[::1]:8443", "::1"}})
	cfg.Client.WSSServerName = "shared.example"
	cfg.Client.EdgeIP = "192.0.2.1"
	check([]rustHub{{"192.0.2.1:8443", "shared.example"}, {"192.0.2.1:9443", "shared.example"}, {"192.0.2.1:8443", "shared.example"}})
}

func TestRustRouting(t *testing.T) {
	cfg := nativeConfig()
	c := &cfg.Client
	c.FallbackAddrs = []string{"backup.test:443"}
	c.WSSMuxRoutes = map[string]config.WSSMuxRoute{"backup.test:443": {EdgeIP: "::1", ServerName: "edge.test"}}
	c.LoadBalance = true
	for _, health := range []bool{false, true} {
		c.HealthFailover = health
		p, reason := planWSSMux(cfg, "client", dualStackAvailable)
		if p == nil || p.routing == nil || p.routing.spread == health || (p.routing.probe != nil) != health {
			t.Fatalf("routing plan for health=%v: %s", health, reason)
		}
		p.selectHub(1)
		if p.addr != "[::1]:443" || p.probe.ServerName != "edge.test" {
			t.Fatal("route override lost")
		}
		p.selectHub(0)
		if p.addr != c.RemoteAddr || p.probe.ServerName != "127.0.0.1" {
			t.Fatal("override leaked to primary")
		}
	}
}

func TestWSSMuxCompatibilitySelection(t *testing.T) {
	for _, test := range []struct {
		name, role string
		change     func(*config.Config)
	}{
		{"hybrid", "client", func(c *config.Config) { c.Client.Transport = config.WSSMUXMPTCP }},
		{"plain", "server", func(c *config.Config) { c.Server.Transport = config.WSMUX }},
		{"custom CA", "client", func(c *config.Config) { c.Client.WSSCAFile = "trusted.pem" }},
		{"simple CA", "client", func(c *config.Config) {
			c.Client.SimpleAuth = true
			c.Client.WSSCAFile = "trusted.pem"
		}},
		{"legacy", "client", func(c *config.Config) { c.Client.WSSAllowLegacyServer = true }},
		{"proxy", "client", func(c *config.Config) { c.Client.Proxy = "socks5://localhost:9000" }},
		{"limits", "server", func(c *config.Config) { c.Server.BandwidthMbps = 5 }},
		{"acme", "server", func(c *config.Config) { c.Server.ACMEDomain = "test.local" }},
		{"pinned", "client", func(c *config.Config) { c.Client.SOPinTCP = true }},
		{"range", "server", func(c *config.Config) { c.Server.Ports = []string{"1-300"} }},
		{"malformed", "server", func(c *config.Config) { c.Server.Ports = []string{"5000=8000;127.0.0.1:6000=8001"} }},
		{"udp", "server", func(c *config.Config) { on := true; c.Server.AcceptUDP = &on }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := nativeConfig()
			test.change(cfg)
			if p, _ := planWSSMux(cfg, test.role, dualStackAvailable); p != nil {
				t.Fatal("unsupported configuration selected Rust")
			}
		})
	}
}

func TestWSSMuxWorkerExecFailure(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux worker")
	}
	f, err := os.CreateTemp(t.TempDir(), "non-executable")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	plan, reason := planWSSMux(nativeConfig(), "server", dualStackAvailable)
	if plan == nil {
		t.Fatal(reason)
	}
	if err := plan.serve(t.Context(), f); !errors.Is(err, errUseGo) {
		t.Fatal(err)
	}
}
