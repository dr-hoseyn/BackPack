package tunnelspec

import (
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
)

func TestStrictTransportRender(t *testing.T) {
	for _, role := range []string{"client", "server"} {
		for _, mode := range []string{"tcp", "wssmux-mptcp"} {
			s := Spec{Name: "strict-render", Role: role, Transport: mode, Token: "private-test-token-123456", RemoteAddr: "127.0.0.1:8080", MPTCP: mode == "tcp", MPTCPRequired: mode == "tcp", MPTCPMinSubflows: 2}
			var c config.Config
			if _, err := toml.Decode(s.Render(), &c); err != nil {
				t.Fatal(err)
			}
			tr, required, enabled, minimum := c.Server.Transport, c.Server.MPTCPRequired, c.Server.MPTCP, c.Server.MPTCPMinSubflows
			if role == "client" {
				tr, required, enabled, minimum = c.Client.Transport, c.Client.MPTCPRequired, c.Client.MPTCP, c.Client.MPTCPMinSubflows
			}
			if string(tr) != mode || required != s.MPTCPRequired || enabled != s.MPTCP || minimum != 2 {
				t.Fatalf("%s/%s lost strict policy", role, mode)
			}
		}
	}
}
