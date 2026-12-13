package network

import (
	"bufio"
	"io"
	"net"
	"sync"
)

// Read several available encrypted records in one socket call. TLS still
// authenticates every record. Never wait for more than the first byte.
type hybridRecordConn struct {
	net.Conn
	readMu  sync.Mutex
	records *bufio.Reader
	scatter *hybridScatter

	outputMu sync.Mutex
	burst    bool
	pending  []byte
	vec      [2][]byte
	buffers  net.Buffers
	writeErr error
}

func (c *hybridRecordConn) UnderlyingConn() net.Conn { return c.Conn }
func (c *hybridRecordConn) Read(p []byte) (int, error) {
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

// Within one bulk WebSocket write, pair adjacent encrypted TLS records.
// TLS reuses its output, so only the first record needs private storage.
// A control write drains any pending data in order. Never wait for a timer
// or a second message, and propagate even a deferred write failure to smux.
func (c *hybridRecordConn) Write(b []byte) (int, error) {
	c.outputMu.Lock()
	defer c.outputMu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	if len(c.pending) > 0 {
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
	if c.burst && len(b) >= tlsRecordPlaintextSize && len(b) < tlsRecordPlaintextSize+512 {
		c.pending = append(c.pending[:0], b...)
		return len(b), nil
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

func (c *hybridRecordConn) startBurst() {
	c.outputMu.Lock()
	c.burst = true
	c.outputMu.Unlock()
}

func (c *hybridRecordConn) endBurst() error {
	c.outputMu.Lock()
	defer c.outputMu.Unlock()
	c.burst = false
	if len(c.pending) > 0 {
		c.writeNow(c.pending)
		c.pending = c.pending[:0]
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
