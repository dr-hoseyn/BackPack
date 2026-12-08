package handlers

import (
	"net"
	"sync"
	"time"

	"github.com/xtaci/smux"
)

// A complete stream can still have one receive buffer in a TCP Write when
// its carrier retires. Bound that final write once the carrier is gone.
const muxRelayCompletedDrain = 5 * time.Second

func waitForCompletedMuxRelay(from, to net.Conn, carrierDone, ownerDone, relayDone <-chan struct{}) bool {
	select {
	case <-carrierDone:
	default:
		return false
	}
	select {
	case <-ownerDone:
		return false
	default:
	}
	for _, conn := range []net.Conn{from, to} {
		if stream, ok := relayConn(conn).(*smux.Stream); ok && stream.IsGracefullyDrained() {
			timer := time.NewTimer(muxRelayCompletedDrain)
			defer timer.Stop()
			select {
			case <-relayDone:
				return true
			case <-ownerDone:
			case <-timer.C:
			}
			return false
		}
	}
	return false
}

// muxRelayTCP distinguishes a completed directional EOF from an interruption
// of the physical carrier. A TCP FIN after an incomplete reply looks like a
// successful end to protocols that read their response until EOF.
type muxRelayTCP struct {
	net.Conn
	tcp         *net.TCPConn
	carrierDone <-chan struct{}
	mu          sync.Mutex
	finished    bool
	closing     bool
}

func wrapMuxRelayTCP(conn net.Conn, carrierDone <-chan struct{}) net.Conn {
	if tcp, ok := relayConn(conn).(*net.TCPConn); ok {
		return &muxRelayTCP{Conn: conn, tcp: tcp, carrierDone: carrierDone}
	}
	return conn
}

func (c *muxRelayTCP) UnderlyingConn() net.Conn { return c.Conn }

func (c *muxRelayTCP) PreservesWriteBatching() {}

func (c *muxRelayTCP) CloseWrite() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return net.ErrClosed
	}
	err := c.tcp.CloseWrite()
	if err == nil {
		c.finished = true
	}
	return err
}

func (c *muxRelayTCP) Close() error {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return net.ErrClosed
	}
	c.closing = true
	if !c.finished {
		select {
		case <-c.carrierDone:
			_ = c.tcp.SetLinger(0)
		default:
		}
	}
	c.mu.Unlock()
	return c.Conn.Close()
}
