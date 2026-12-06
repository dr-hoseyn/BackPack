package cmd

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/sirupsen/logrus"
)

// `backpack check` asks CheckConfigFile, so it has to give the answer Run
// would: accept what starts, and refuse what the engine refuses, for the
// engine's reason.
func TestCheckConfigFileGivesTheEnginesAnswer(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	good := write("good.toml", `[server]
bind_addr = "0.0.0.0:8443"
transport = "tcp"
token = "a-long-enough-token-for-a-test"
ports = ["443=127.0.0.1:2096"]
`)
	if err := CheckConfigFile(good); err != nil {
		t.Fatalf("a config the engine runs was refused: %v", err)
	}

	unknown := write("unknown.toml", `[server]
bind_addr = "0.0.0.0:8443"
transport = "carrier-pigeon"
token = "a-long-enough-token-for-a-test"
ports = ["443"]
`)
	if err := CheckConfigFile(unknown); err == nil || !strings.Contains(err.Error(), "carrier-pigeon") {
		t.Fatalf("an unknown transport was not refused by name: %v", err)
	}

	if err := CheckConfigFile(write("broken.toml", "[server\n")); err == nil {
		t.Fatal("an unparsable file was accepted")
	}
}

func TestCheckConfigFileRejectsAnOverflowingFallbackDwell(t *testing.T) {
	maxSeconds := int64(math.MaxInt64 / int64(time.Second))
	if maxSeconds >= int64(math.MaxInt) {
		t.Skip("int cannot represent a dwell that overflows time.Duration")
	}
	path := filepath.Join(t.TempDir(), "wssmux.toml")
	for _, tt := range []struct{ role, endpoint string }{
		{"client", `remote_addr = "127.0.0.1:443"`},
		{"server", `bind_addr = "127.0.0.1:443"`},
	} {
		t.Run(tt.role, func(t *testing.T) {
			write := func(seconds int64) {
				t.Helper()
				body := fmt.Sprintf("[%s]\n%s\ntransport = 'wssmux'\ntoken = 'private-test-token'\nfallback_transports = ['tcp']\nfallback_dwell = %d\n", tt.role, tt.endpoint, seconds)
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			write(maxSeconds)
			if err := CheckConfigFile(path); err != nil {
				t.Fatalf("largest supported dwell was refused: %v", err)
			}
			write(maxSeconds + 1)
			if err := CheckConfigFile(path); err == nil || !strings.Contains(err.Error(), "["+tt.role+"] fallback_dwell") {
				t.Fatalf("CheckConfigFile returned %v, want a %s fallback_dwell error", err, tt.role)
			}
		})
	}
}

// check --json owns stdout: the engine's warnings during a check go to stderr,
// never ahead of the JSON.
func TestCheckConfigFileKeepsItsLogOffStdout(t *testing.T) {
	var stdout bytes.Buffer
	saved := logger.Out
	logger.SetOutput(&stdout) // stands in for the engine's usual stdout
	defer logger.SetOutput(saved)
	level := logger.GetLevel()
	logger.SetLevel(logrus.InfoLevel) // the suite runs the engine quiet
	defer logger.SetLevel(level)

	p := filepath.Join(t.TempDir(), "notoken.toml")
	// No token: the engine warns that the public default is in use.
	if err := os.WriteFile(p, []byte("[server]\nbind_addr = \"0.0.0.0:8443\"\ntransport = \"tcp\"\nports = [\"443\"]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = CheckConfigFile(p)
	if stdout.Len() != 0 {
		t.Fatalf("the check logged to stdout: %q", stdout.String())
	}
	if logger.Out != &stdout {
		t.Fatal("the check did not put the engine's log output back")
	}
}

func TestTCPFWDConfigDefaultsAndValidation(t *testing.T) {
	cfg := &config.Config{Client: config.ClientConfig{
		RemoteAddr: "127.0.0.1:3443",
		Transport:  config.TCPFWD,
	}}
	applyDefaults(cfg)
	if cfg.Client.ConnectionPool != config.TCPFWDDefaultPool {
		t.Fatalf("pool = %d, want %d", cfg.Client.ConnectionPool, config.TCPFWDDefaultPool)
	}
	if err := validateConfig(cfg); err == nil || !strings.Contains(err.Error(), "explicit shared token") {
		t.Fatalf("the built-in token was not rejected: %v", err)
	}
	cfg.Client.Token = "random-shared-token-for-test"
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("valid tcpfwd configuration was refused: %v", err)
	}
	cfg.Client.ConnectionPool = config.TCPFWDMaxPool + 1
	if err := validateConfig(cfg); err == nil || !strings.Contains(err.Error(), "connection_pool") {
		t.Fatalf("pool above the limit was not rejected: %v", err)
	}
}

func TestTCPFWDXMPPRejectsUnusableBufferLimits(t *testing.T) {
	for _, server := range []bool{false, true} {
		for _, fallback := range []bool{false, true} {
			cfg := &config.Config{}
			transport := config.TCPFWDXMPP
			var fallbacks []config.TransportType
			if fallback {
				transport = config.TCP
				fallbacks = []config.TransportType{config.TCPFWDXMPP}
			}
			if server {
				cfg.Server = config.ServerConfig{BindAddr: "127.0.0.1:3443", Transport: transport, FallbackTransports: fallbacks, Token: "random-shared-token-for-test", Ports: []string{"443"}}
			} else {
				cfg.Client = config.ClientConfig{RemoteAddr: "127.0.0.1:3443", Transport: transport, FallbackTransports: fallbacks, Token: "random-shared-token-for-test"}
			}
			applyDefaults(cfg)
			if server {
				cfg.Server.MaxReceiveBuffer = 4194304
				cfg.Server.MaxStreamBuffer = 33554432
			} else {
				cfg.Client.MaxReceiveBuffer = 4194304
				cfg.Client.MaxStreamBuffer = 33554432
			}
			if err := validateConfig(cfg); err == nil || !strings.Contains(err.Error(), "mux_streambuffer") {
				t.Fatalf("server=%t fallback=%t: invalid windows accepted: %v", server, fallback, err)
			}
			if server {
				cfg.Server.MaxStreamBuffer = 1048576
			} else {
				cfg.Client.MaxStreamBuffer = 1048576
			}
			if err := validateConfig(cfg); err != nil {
				t.Fatalf("server=%t fallback=%t: valid windows rejected: %v", server, fallback, err)
			}
		}
	}
}

func TestCheckRejectsAnInvalidHalfCloseTimeout(t *testing.T) {
	for _, role := range []string{"server", "client"} {
		t.Run(role, func(t *testing.T) {
			addrKey := "bind_addr"
			if role == "client" {
				addrKey = "remote_addr"
			}
			path := filepath.Join(t.TempDir(), "wsmux.toml")
			for _, seconds := range []int64{0, 90, -1, 9223372037} {
				body := fmt.Sprintf("[%s]\n%s = %q\ntransport = %q\ntoken = %q\nhalf_close_timeout = %d\n",
					role, addrKey, "127.0.0.1:8443", "wsmux", "a-long-enough-token-for-a-test", seconds)
				if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
				err := CheckConfigFile(path)
				if seconds == 0 || seconds == 90 {
					if err != nil {
						t.Fatalf("half_close_timeout = %d was refused: %v", seconds, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), "half_close_timeout") {
					t.Fatalf("half_close_timeout = %d was not refused by name: %v", seconds, err)
				}
			}
		})
	}
}
