package cmd

import (
	"testing"

	"github.com/backpack/backpack/config"
)

func TestStrictTransportPolicy(t *testing.T) {
	for _, tr := range []config.TransportType{config.TCP, config.WSSMUX} {
		var c config.Config
		c.Client.Transport, c.Server.Transport = tr, tr
		c.Client.MPTCP, c.Server.MPTCP = true, true
		c.Client.MPTCPRequired, c.Server.MPTCPRequired = true, true
		c.Client.MPTCPMinSubflows, c.Server.MPTCPMinSubflows = 1, 2
		if err := checkMPTCP(&c); err != nil {
			t.Fatal(err)
		}
		for i, mutate := range []func(*config.Config){
			func(x *config.Config) { x.Server.MPTCP = false },
			func(x *config.Config) { x.Client.MPTCPMinSubflows = -1 },
			func(x *config.Config) { x.Server.MPTCPMinSubflows = 33 },
			func(x *config.Config) { x.Server.MPTCPRequired = false },
			func(x *config.Config) { x.Client.Proxy = "socks5://127.0.0.1:8080" },
			func(x *config.Config) { x.Client.FallbackTransports = []config.TransportType{config.WS} },
			func(x *config.Config) { x.Server.Transport = config.WSMUX },
			func(x *config.Config) { x.Client.Transport = config.WSSMUX; x.Client.MPTCPRequired = false },
		} {
			bad := c
			mutate(&bad)
			if checkMPTCP(&bad) == nil {
				t.Errorf("%s invalid config %d accepted", tr, i)
			}
		}
	}
}
