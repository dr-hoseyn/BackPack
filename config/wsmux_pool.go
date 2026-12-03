package config

import "fmt"

// ConnectionPoolOrDefault returns the pool size used by the reverse client.
func (c ClientConfig) ConnectionPoolOrDefault() int {
	if c.ConnectionPool > 0 {
		return c.ConnectionPool
	}
	if IsTCPForward(c.Transport) {
		return TCPFWDDefaultPool
	}
	return 32
}

// ValidateWSMuxSessionLimit checks the client ceiling using the same initial
// pool size as startup, including when a config omits the pool size.
func (c ClientConfig) ValidateWSMuxSessionLimit() error {
	if c.WSMuxMaxSessions < 0 || c.WSMuxMaxSessions > 65536 {
		return fmt.Errorf("wsmux_max_sessions must be between 0 and 65536")
	}
	if c.WSMuxMaxSessions > 0 && c.WSMuxMaxSessions < c.ConnectionPoolOrDefault() {
		return fmt.Errorf("wsmux_max_sessions must be at least connection_pool")
	}
	return nil
}
