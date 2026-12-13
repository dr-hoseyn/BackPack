package handlers

import (
	"net"
	"sync"
	"time"

	"github.com/xtaci/smux"
)

// Give the relay a bounded interval to deliver a complete reply after carrier loss.
const muxRelayCompletedDrain = 5 * time.Second

func (c *muxRelayTCP) waitForReply(ownerDone, replyDone <-chan struct{}) {
	if !c.drainingReply() {
		return
	}
	select {
	case <-ownerDone:
		return
	case <-replyDone:
		return
	default:
	}
	timer := time.NewTimer(muxRelayCompletedDrain)
	defer timer.Stop()
	select {
	case <-replyDone:
	case <-ownerDone:
	case <-timer.C:
	}
}

func (c *muxRelayTCP) drainingReply() bool {
	select {
	case <-c.carrierDone:
		return c.mux != nil && c.mux.CanDrainCompletedReads()
	default:
		return false
	}
}

// muxRelayTCP distinguishes a completed directional EOF from an interruption
// of the physical carrier. A TCP FIN after an incomplete reply looks like a
// successful end to protocols that read their response until EOF.
type muxRelayTCP struct {
	net.Conn
	tcp         *net.TCPConn
	backend     bool // WSSMux client side only, fixed before either copy starts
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
