package tunnelspec

import (
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
)

func TestStrictTransportRender(t *testing.T) {
	for _, role := range []string{"client", "server"} {
		for _, mode := range []string{"tcp", "wssmux"} {
			s := Spec{Name: "strict-render", Role: role, Transport: mode, Token: "private-test-token-123456", RemoteAddr: "127.0.0.1:8080", MPTCP: true, MPTCPRequired: true, MPTCPMinSubflows: 2}
			var c config.Config
			if _, err := toml.Decode(s.Render(), &c); err != nil {
				t.Fatal(err)
			}
			if role == "client" && (!c.Client.MPTCP || !c.Client.MPTCPRequired || c.Client.MPTCPMinSubflows != 2) || role == "server" && (!c.Server.MPTCP || !c.Server.MPTCPRequired || c.Server.MPTCPMinSubflows != 2) {
				t.Fatalf("%s/%s lost strict policy", role, mode)
			}
		}
	}
}
