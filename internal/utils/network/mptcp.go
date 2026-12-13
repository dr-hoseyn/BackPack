package network

import (
	"fmt"
	"net"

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
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return fmt.Errorf("expected native MPTCP socket, got %T", c)
	}
	var paths [2]mptcpmux.Path
	_, err := mptcpmux.InspectInto(tcp, paths[:0])
	return err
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
