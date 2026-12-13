package network

import (
	"log/slog"
	"net"
	"sync/atomic"
)

var ordinary, unknown, negotiated atomic.Uint64

// Count every compatibility result, and log failures at powers of two.
// A burst of failed negotiations must not fill the log with peer addresses.
func ReportMPTCP(c *net.TCPConn) {
	on, err := c.MultipathTCP()
	var n uint64
	state := "tcp_fallback"
	switch {
	case err != nil:
		n = unknown.Add(1)
		state = "unknown"
	case on:
		negotiated.Add(1)
		return
	default:
		n = ordinary.Add(1)
	}
	if n&(n-1) == 0 {
		slog.Warn("MPTCP negotiation", "result", state, "total", n)
	}
}

type Negotiations struct {
	Negotiated uint64 `json:"negotiated"`
	Fallback   uint64 `json:"tcp_fallback"`
	Unknown    uint64 `json:"unknown"`
}

func MPTCPNegotiations() *Negotiations {
	s := Negotiations{Negotiated: negotiated.Load(), Fallback: ordinary.Load(), Unknown: unknown.Load()}
	if s == (Negotiations{}) {
		return nil
	}
	return &s
}

// MPTCPStatus reports negotiation, not the number of available subflows. Extra
// paths are managed by Linux's path manager, outside this process.
func MPTCPStatus(c *net.TCPConn) string {
	on, err := c.MultipathTCP()
	if err != nil {
		return "MPTCP negotiation unknown"
	}
	if on {
		return "MPTCP negotiated"
	}
	return "ordinary TCP (MPTCP fallback)"
}
