package cmd

import (
	"testing"

	"github.com/backpack/backpack/config"
)

func TestStrictTransportPolicy(t *testing.T) {
	for _, tr := range []config.TransportType{config.TCP, config.WSSMUXMPTCP} {
		var c config.Config
		c.Client.Transport, c.Server.Transport = tr, tr
		if tr == config.TCP {
			c.Client.MPTCP, c.Server.MPTCP = true, true
			c.Client.MPTCPRequired, c.Server.MPTCPRequired = true, true
		}
		c.Client.MPTCPMinSubflows, c.Server.MPTCPMinSubflows = 1, 2
		if err := checkMPTCP(&c); err != nil {
			t.Fatal(err)
		}
		for i, mutate := range []func(*config.Config){
			func(x *config.Config) { x.Server.MPTCP = false; x.Server.Transport = config.TCP },
			func(x *config.Config) { x.Client.MPTCPMinSubflows = -1 },
			func(x *config.Config) { x.Server.MPTCPMinSubflows = 33 },
			func(x *config.Config) { x.Server.MPTCPRequired = false; x.Server.Transport = config.WSSMUX },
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

func TestStrictTransportKeepsOrdinaryWSSMuxOnTCP(t *testing.T) {
	var c config.Config
	c.Server.Transport, c.Client.Transport = config.WSSMUX, config.WSSMUX
	if err := checkMPTCP(&c); err != nil {
		t.Fatal(err)
	}
	c.Client.MPTCP, c.Client.MPTCPRequired = true, true
	if checkMPTCP(&c) == nil {
		t.Fatal("ordinary wssmux accepted Hybrid flags")
	}
}
