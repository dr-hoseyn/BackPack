package cmd

import (
	"fmt"
	"runtime"
	"strings"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/backpack/backpack/internal/utils/network"

	"github.com/xtaci/smux"
)

func checkMPTCP(c *config.Config) error {
	for _, side := range []struct {
		required, enabled bool
		minimum           int
		transport         config.TransportType
		fallbacks         []config.TransportType
		managed           bool
		proxy             string
	}{
		{c.Server.MPTCPRequired, c.Server.MPTCP, c.Server.MPTCPMinSubflows, c.Server.Transport, c.Server.FallbackTransports, c.Server.Managed(), ""},
		{c.Client.MPTCPRequired, c.Client.MPTCP, c.Client.MPTCPMinSubflows, c.Client.Transport, c.Client.FallbackTransports, c.Client.Managed(), c.Client.Proxy},
	} {
		if side.minimum < 0 || side.minimum > 32 || (side.minimum != 0 && !side.required) {
			return fmt.Errorf("mptcp_min_subflows requires mptcp_required and a value from 1 to 32, or zero to use the default")
		}
		if side.required && (!side.enabled || len(side.fallbacks) > 0 || (side.transport != config.TCP && side.transport != config.WSSMUX)) {
			return fmt.Errorf("mptcp_required needs mptcp = true on tcp or wssmux without fallback_transports")
		}
		if side.enabled && side.transport == config.WSSMUX && !side.required {
			return fmt.Errorf("wssmux with mptcp requires mptcp_required = true")
		}
		if !side.enabled && side.transport != config.MPTCPMUX {
			continue
		}
		if runtime.GOOS != "linux" || side.managed || side.proxy != "" {
			return fmt.Errorf("mptcp requires native Linux TCP tunnel sockets without managed helpers or an outbound proxy")
		}
		if side.transport != config.WSSMUX && side.transport != config.MPTCPMUX && side.transport != config.TCP && side.transport != config.TCPMUX && side.transport != config.STEALTH {
			return fmt.Errorf("mptcp applies only to tcp, stealth, tcpmux and strict wssmux")
		}
	}
	s, cl := c.Server, c.Client
	check := func(token string, version, frame, receive, stream int) error {
		if strings.TrimSpace(token) == "" || strings.TrimSpace(token) == config.DefaultReverseToken {
			return fmt.Errorf("mptcpmux requires a private token")
		}
		if version != 0 && version != 2 {
			return fmt.Errorf("mptcpmux requires mux_version 2 or auto")
		}
		return smux.VerifyConfig(network.SmuxConfig(2, network.MuxSettings{MaxFrameSize: frame, MaxReceiveBuffer: receive, MaxStreamBuffer: stream}))
	}
	if s.Transport == config.MPTCPMUX {
		if err := check(s.Token, s.MuxVersion, s.MaxFrameSize, s.MaxReceiveBuffer, s.MaxStreamBuffer); err != nil {
			return err
		}
		if _, err := mptcpmux.Server(s.TLSCertFile, s.TLSKeyFile); err != nil {
			return fmt.Errorf("mptcpmux tls_cert and tls_key: %w", err)
		}
	}
	if cl.Transport == config.MPTCPMUX {
		if err := check(cl.Token, cl.MuxVersion, cl.MaxFrameSize, cl.MaxReceiveBuffer, cl.MaxStreamBuffer); err != nil {
			return err
		}
		if _, err := mptcpmux.Client(cl.RemoteAddr, cl.ServerName, cl.WSSCAFile, 0); err != nil {
			return fmt.Errorf("mptcpmux verification: %w", err)
		}
	}
	return nil
}
