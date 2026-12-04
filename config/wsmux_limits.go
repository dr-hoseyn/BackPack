package config

import (
	"fmt"
	"math"
	"time"
)

// EffectiveConnectionPool returns the warm pool size used by the engine.
func (c *ClientConfig) EffectiveConnectionPool() int {
	if c.ConnectionPool > 0 {
		return c.ConnectionPool
	}
	if IsTCPForward(c.Transport) {
		return TCPFWDDefaultPool
	}
	return 32
}

// ValidateWSMuxSessionLimits checks the physical caps for both tunnel roles.
func (cfg *Config) ValidateWSMuxSessionLimits() error {
	if limit := cfg.Server.WSSMuxMaxSessions; limit < 0 || limit > 65536 {
		return fmt.Errorf("server wssmux_max_sessions must be between 0 and 65536")
	}
	if limit := cfg.Client.WSMuxMaxSessions; limit < 0 || limit > 65536 {
		return fmt.Errorf("wsmux_max_sessions must be between 0 and 65536")
	}
	if limit := cfg.Client.WSMuxMaxSessions; limit > 0 && limit < cfg.Client.EffectiveConnectionPool() {
		return fmt.Errorf("wsmux_max_sessions must be at least connection_pool")
	}
	return nil
}

// ValidateWSMuxHalfCloseTimeouts checks seconds before conversion to time.Duration.
func ValidateWSMuxHalfCloseTimeouts(timeouts ...int) error {
	const maxSeconds = math.MaxInt64 / int64(time.Second)
	for _, seconds := range timeouts {
		if seconds < 0 || int64(seconds) > maxSeconds {
			return fmt.Errorf("half_close_timeout must be between 0 and %d seconds", maxSeconds)
		}
	}
	return nil
}
