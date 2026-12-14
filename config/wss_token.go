package config

import (
	"fmt"
	"strings"
)

// DefaultReverseToken is the public compatibility token used by legacy reverse transports.
const DefaultReverseToken = "backpack"

// ValidateWSSPrivateToken requires a private token for each active WSS endpoint,
// including endpoints with WSS or WSSMux in their fallback chain.
func (cfg *Config) ValidateWSSPrivateToken() error {
	for _, side := range []struct {
		name, addr, token string
		primary           TransportType
		fallbacks         []TransportType
	}{
		{"server", cfg.Server.BindAddr, cfg.Server.Token, cfg.Server.Transport, cfg.Server.FallbackTransports},
		{"client", cfg.Client.RemoteAddr, cfg.Client.Token, cfg.Client.Transport, cfg.Client.FallbackTransports},
	} {
		if side.addr == "" {
			continue
		}
		secure := side.primary == WSS || side.primary == WSSMUX || side.primary == WSSMUXMPTCP
		for _, tr := range side.fallbacks {
			secure = secure || tr == WSS || tr == WSSMUX || tr == WSSMUXMPTCP
		}
		token := strings.TrimSpace(side.token)
		if secure && (token == "" || token == DefaultReverseToken) {
			return fmt.Errorf("%s WSS requires a private token; set the same strong random token on both peers instead of the public built-in default", side.name)
		}
	}
	return nil
}
