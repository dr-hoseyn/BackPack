package network

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

// RequireMPTCP takes ownership of a native listener, including on failure.
// Keep the original TCPConn visible to TLS, socket tuning and splice.
func RequireMPTCP(l net.Listener) (net.Listener, error) {
	if err := mptcpmux.CheckListener(l); err != nil {
		l.Close()
		return nil, err
	}
	return verifiedListener{l}, nil
}

type verifiedListener struct{ net.Listener }

func (l verifiedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if err = verifyMPTCP(c); err == nil {
			return c, nil
		}
		// Refuse only this peer. An Accept error would stop http.ServeTLS.
		c.Close()
	}
}

func verifyMPTCP(c net.Conn) error {
	return WaitMPTCPSubflows(context.Background(), c, 1)
}

// WaitMPTCPSubflows checks admission only. An established carrier can
// continue on a surviving path. Never wait for MP_JOIN in an Accept loop.
func WaitMPTCPSubflows(ctx context.Context, c net.Conn, minimum int) error {
	if minimum < 0 || minimum > 32 {
		return fmt.Errorf("invalid MPTCP subflow minimum %d", minimum)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tcp, ok := tcpMuxPressureConn(c).(*net.TCPConn)
	if !ok {
		return fmt.Errorf("expected native MPTCP socket, got %T", c)
	}
	var paths [2]mptcpmux.Path
	current, err := mptcpmux.InspectInto(tcp, paths[:0])
	if err != nil || len(current) >= minimum {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("MPTCP admission has %d established subflows, need %d: %w", len(current), minimum, ctx.Err())
		case <-ticker.C:
			current, err = mptcpmux.InspectInto(tcp, current[:0])
			if err != nil {
				return err
			}
			if ctx.Err() == nil && len(current) >= minimum {
				return nil
			}
		}
	}
}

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
