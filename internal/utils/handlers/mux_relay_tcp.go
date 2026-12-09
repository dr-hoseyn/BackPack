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

func waitForCompletedMuxRelay(stream *smux.Stream, carrierDone, ownerDone, relayDone <-chan struct{}) bool {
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
	if !stream.CanDrainCompletedReads() {
		return false
	}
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

// muxRelayTCP distinguishes a completed directional EOF from an interruption
// of the physical carrier. A TCP FIN after an incomplete reply looks like a
// successful end to protocols that read their response until EOF.
type muxRelayTCP struct {
	net.Conn
	tcp         *net.TCPConn
	carrierDone <-chan struct{}
	mux         *smux.Stream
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
	if c.finished {
		return nil
	}
	// Decide before asking the kernel to send FIN. Once FIN has been sent,
	// the peer can observe EOF before Close has a chance to reset the socket.
	select {
	case <-c.carrierDone:
		if c.mux == nil || !c.mux.CanDrainCompletedReads() {
			return net.ErrClosed
		}
	default:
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
