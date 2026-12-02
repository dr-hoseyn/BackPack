package transport

import (
	"net"
	"sync/atomic"

	"github.com/xtaci/smux"
)

const wssMuxBulkStreamBytes = 256 << 10

// wssMuxBulkStream counts an established stream after either relay direction
// has carried enough payload to identify a bulk transfer. Each direction has
// one caller and the relay joins both before releasing the count.
type wssMuxBulkStream struct {
	*smux.Stream
	active       *atomic.Int32
	counted      atomic.Bool
	readBytes    int
	writtenBytes int
}

func (s *wssMuxBulkStream) UnderlyingConn() net.Conn { return s.Stream }

func (s *wssMuxBulkStream) Read(p []byte) (int, error) {
	n, err := s.Stream.Read(p)
	s.observe(&s.readBytes, n)
	return n, err
}

func (s *wssMuxBulkStream) Write(p []byte) (int, error) {
	n, err := s.Stream.Write(p)
	s.observe(&s.writtenBytes, n)
	return n, err
}

func (s *wssMuxBulkStream) observe(total *int, n int) {
	if *total >= wssMuxBulkStreamBytes {
		return
	}
	*total = min(*total+n, wssMuxBulkStreamBytes)
	if *total == wssMuxBulkStreamBytes && s.counted.CompareAndSwap(false, true) {
		s.active.Add(1)
	}
}

func (s *wssMuxBulkStream) release() {
	if s.counted.Load() {
		s.active.Add(-1)
	}
}
