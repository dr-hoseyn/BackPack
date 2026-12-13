package network

import (
	"bufio"
	"net"
	"sync"
)

// Read several available encrypted records in one socket call. TLS still
// authenticates every record. Never wait for more than the first byte.
type hybridRecordConn struct {
	net.Conn
	readMu  sync.Mutex
	records *bufio.Reader
}

func (c *hybridRecordConn) UnderlyingConn() net.Conn { return c.Conn }
func (c *hybridRecordConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.records == nil {
		if len(p) < 8192 {
			return c.Conn.Read(p)
		}
		c.records = bufio.NewReaderSize(c.Conn, 128<<10)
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
