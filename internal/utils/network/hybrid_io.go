package network

import (
	"bufio"
	"io"
	"net"
	"os"
	"sync"
)

// Read several available encrypted records in one socket call. TLS still
// authenticates every record. Never wait for more than the first byte.
type hybridRecordConn struct {
	net.Conn
	lan              bool // opt-in LAN profile
	ordinary         bool // ordinary WSSMux, write gathering only
	manualSendBuffer bool
	readMu           sync.Mutex
	records          *bufio.Reader
	scatter          *hybridScatter

	outputMu   sync.Mutex
	bulkBBR    bool // one-shot client hint, protected by outputMu
	stageLimit int
	pending    []byte
	vec        [2][]byte
	buffers    net.Buffers
	writeErr   error
}

func (c *hybridRecordConn) UnderlyingConn() net.Conn { return c.Conn }
func (c *hybridRecordConn) Read(p []byte) (int, error) {
	if c.lan || c.ordinary {
		return c.Conn.Read(p)
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if len(p) == 0 {
		return 0, nil
	}
	if c.records == nil && c.scatter == nil {
		if len(p) < 8192 {
			return c.Conn.Read(p)
		}
		c.scatter = newHybridScatter(c.Conn)
		if c.scatter == nil {
			c.records = bufio.NewReaderSize(c.Conn, 128<<10)
		}
	}
	if c.scatter != nil {
		return c.scatter.Read(p)
	}
	return c.records.Read(p)
}

// WSSMuxLANListener installs a record writer below TLS. Until
// the upgrade selects a framed v2 data session, writes pass straight through.
func WSSMuxLANListener(l net.Listener) net.Listener {
	return WSSMuxLANListenerWithBuffer(l, 0)
}

// WSSMuxLANListenerWithBuffer preserves an operator's explicit SO_SNDBUF.
func WSSMuxLANListenerWithBuffer(l net.Listener, sendBuffer int) net.Listener {
	lan := os.Getenv("BP_WSSMUX_FAST_LAN") == "1"
	if !lan && l == nil {
		return nil
	}
	return lanRecordListener{Listener: l, lan: lan, manualSendBuffer: sendBuffer > 0}
}

type lanRecordListener struct {
	net.Listener
	lan              bool
	manualSendBuffer bool
}

func (l lanRecordListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return wssMuxRecords(c, l.lan, l.manualSendBuffer), nil
}

func lanRecordDial(c net.Conn) net.Conn {
	return lanRecordDialWithBuffer(c, 0)
}

func lanRecordDialWithBuffer(c net.Conn, sendBuffer int) net.Conn {
	return wssMuxRecords(c, os.Getenv("BP_WSSMUX_FAST_LAN") == "1", sendBuffer > 0)
}

// Ordinary WSSMux can gather encrypted records only on sockets with
// vectored writes. Leave proxy wrappers and other transports untouched.
func wssMuxRecords(c net.Conn, lan, manual bool) net.Conn {
	if _, tcp := c.(*net.TCPConn); !tcp && !lan {
		return c
	}
	return &hybridRecordConn{Conn: c, lan: lan, ordinary: !lan, manualSendBuffer: manual}
}

// HybridRecordListener buffers encrypted reads above strict MPTCP verification
// and below TLS. It must wrap only a successfully verified listener.
type HybridRecordListener struct{ net.Listener }

func (l HybridRecordListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &hybridRecordConn{Conn: c}, nil
}

// A standalone smux heartbeat gives idle connections a chance to release
// their scratch space without a timer or a pool lookup on every bulk write.
func (c *hybridRecordConn) releaseRecordBuffer() {
	c.outputMu.Lock()
	if c.stageLimit == 0 && len(c.pending) == 0 {
		c.pending = nil
	}
	c.outputMu.Unlock()
}

// Gather full encrypted records within one bulk WebSocket message.
// TLS reuses its output, so pending data must be copied before returning.
// A control write drains any pending data in order. Never wait for a timer
// or a second message, and propagate even a deferred write failure to smux.
func (c *hybridRecordConn) Write(b []byte) (int, error) {
	c.outputMu.Lock()
	defer c.outputMu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	// Preserve the raw socket's write semantics for handshakes, v1,
	// control channels and all messages outside an active bulk write.
	if c.ordinary && c.stageLimit == 0 {
		return c.Conn.Write(b)
	}
	// Small control writes on MPTCP can give BBR very low delivery
	// samples before the first upload. Opted-in dials start on CUBIC.
	// Request BBR once at the first full-sized encrypted write, even
	// when smux does not use owned buffers. Never retry on a live flow.
	if c.bulkBBR && len(b) >= tlsRecordPlaintextSize {
		c.bulkBBR = false
		if tcp, ok := c.Conn.(*net.TCPConn); ok {
			if raw, err := tcp.SyscallConn(); err == nil {
				_ = raw.Control(func(fd uintptr) { setCongestion(fd, "bbr") })
			}
		}
	}
	if len(c.pending) < c.stageLimit && len(b) >= tlsRecordPlaintextSize && len(b) < tlsRecordPlaintextSize+512 {
		if cap(c.pending) < c.stageLimit {
			c.pending = make([]byte, 0, c.stageLimit+4*512)
		}
		c.pending = append(c.pending, b...)
		return len(b), nil
	}
	if len(c.pending) > 0 {
		// Only TCP is known to implement writev here. The generic
		// net.Buffers loop advances to the tail on a short, nil-error
		// write, leaving a gap in the TLS stream.
		if _, ok := c.Conn.(*net.TCPConn); !ok {
			_, err := c.writeNow(c.pending)
			c.pending = c.pending[:0]
			if err != nil {
				return 0, err
			}
			return c.writeNow(b)
		}
		prev := len(c.pending)
		c.vec[0], c.vec[1] = c.pending, b
		c.buffers = c.vec[:]
		n, err := c.buffers.WriteTo(c.Conn)
		clear(c.vec[:])
		c.buffers = nil
		c.pending = c.pending[:0]
		if n != int64(prev+len(b)) && err == nil {
			err = io.ErrShortWrite
		}
		c.writeErr = err
		return min(len(b), max(0, int(n)-prev)), err
	}
	return c.writeNow(b)
}

func (c *hybridRecordConn) writeNow(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	c.writeErr = err
	return n, err
}

func (c *hybridRecordConn) startMessage(size int) {
	c.outputMu.Lock()
	switch {
	case c.ordinary:
		// Pair adjacent records even when the message spans more than four.
		c.stageLimit = tlsRecordPlaintextSize
	case c.lan && size > 2*tlsRecordPlaintextSize:
		c.stageLimit = min(3, (size-1)/tlsRecordPlaintextSize) * tlsRecordPlaintextSize
	case size > 4*tlsRecordPlaintextSize:
		c.stageLimit = 4 * tlsRecordPlaintextSize
	default:
		c.stageLimit = tlsRecordPlaintextSize
	}
	c.outputMu.Unlock()
}

func (c *hybridRecordConn) endBurst() error {
	c.outputMu.Lock()
	defer c.outputMu.Unlock()
	c.stageLimit = 0
	if len(c.pending) > 0 {
		c.writeNow(c.pending)
		c.pending = c.pending[:0]
	}
	if c.writeErr != nil {
		c.pending = nil
	}
	return c.writeErr
}

// Find our own wrapper through TLS and instrumentation layers. Never
// bypass verification or write plaintext to the underlying connection.
func recordLayer(c net.Conn) *hybridRecordConn {
	for range 8 {
		switch v := c.(type) {
		case *hybridRecordConn:
			return v
		case interface{ UnderlyingConn() net.Conn }:
			c = v.UnderlyingConn()
		case interface{ NetConn() net.Conn }:
			c = v.NetConn()
		default:
			return nil
		}
	}
	return nil
}
