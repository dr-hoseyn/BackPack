package tunnelspec

import (
	"fmt"
	"os"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/app"
)

func TestKCPFallbackTuningSurvivesAnUnrelatedEdit(t *testing.T) {
	withTempConfigDir(t)
	want := config.KCPConfig{
		MTU: 1250, Interval: 10, Resend: 2, NoDelay: 1, NoCongestion: 1,
		SndWnd: 2048, RcvWnd: 1024, AckNoDelay: true, DataShards: 10, ParityShards: 3,
	}
	for _, transport := range []string{"kcp", "dns", "xdi", "pck", "wssmux"} {
		for _, role := range []string{"server", "client"} {
			t.Run(transport+"/"+role, func(t *testing.T) {
				load := loadClient
				endpoint := "remote_addr"
				if role == "server" {
					load = LoadServer
					endpoint = "bind_addr"
				}
				name := transport + "-" + role
				input := fmt.Sprintf(`[%s]
%s = "127.0.0.1:443"
transport = "tcp"
fallback_transports = [%q]
kcp_mtu = 1250
kcp_interval = 10
kcp_resend = 2
kcp_nodelay = 1
kcp_nocongestion = 1
kcp_sndwnd = 2048
kcp_rcvwnd = 1024
kcp_acknodelay = true
kcp_datashards = 10
kcp_parityshards = 3
`, role, endpoint, transport)
				if err := os.WriteFile(app.ConfigPath(name), []byte(input), 0o600); err != nil {
					t.Fatal(err)
				}
				s, err := load(name)
				if err != nil {
					t.Fatal(err)
				}
				s.KeepAlive = 60
				var edited config.Config
				if _, err := toml.Decode(s.Render(), &edited); err != nil {
					t.Fatal(err)
				}
				got := edited.Client.KCPConfig
				if role == "server" {
					got = edited.Server.KCPConfig
				}
				expected := want
				if transport == "wssmux" {
					expected = config.KCPConfig{}
				}
				if got != expected {
					t.Fatalf("edited KCP tuning = %+v, want %+v", got, expected)
				}
			})
		}
	}
}
