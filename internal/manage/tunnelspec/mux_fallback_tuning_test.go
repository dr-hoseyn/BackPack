package tunnelspec

import (
	"fmt"
	"os"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/app"
)

func TestMuxFallbackTuningSurvivesAnUnrelatedEdit(t *testing.T) {
	withTempConfigDir(t)
	for _, transport := range []string{"wssmux", "tcpmux", "ws"} {
		for _, role := range []string{"server", "client"} {
			t.Run(transport+"/"+role, func(t *testing.T) {
				load := loadClient
				endpointKey, concurrencyKey := "remote_addr", "mux_session"
				if role == "server" {
					load = LoadServer
					endpointKey, concurrencyKey = "bind_addr", "mux_con"
				}
				name := transport + "-" + role
				tuning := [5]int{24, 2, 16384, 4194304, 524288}
				input := fmt.Sprintf(`[%s]
%s = "127.0.0.1:443"
transport = "tcp"
fallback_transports = [%q]
%s = %d
mux_version = %d
mux_framesize = %d
mux_recievebuffer = %d
mux_streambuffer = %d
`, role, endpointKey, transport, concurrencyKey, tuning[0], tuning[1], tuning[2], tuning[3], tuning[4])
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
				c := edited.Client
				got := [5]int{c.MuxSession, c.MuxVersion, c.MaxFrameSize, c.MaxReceiveBuffer, c.MaxStreamBuffer}
				if role == "server" {
					v := edited.Server
					got = [5]int{v.MuxCon, v.MuxVersion, v.MaxFrameSize, v.MaxReceiveBuffer, v.MaxStreamBuffer}
				}
				if transport == "ws" {
					tuning = [5]int{}
				}
				if got != tuning {
					t.Fatalf("edited mux settings = %v, want %v", got, tuning)
				}
			})
		}
	}
}
