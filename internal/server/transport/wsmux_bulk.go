package transport

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	wssMuxBulkStreamBytes = 256 << 10
	wssMuxBulkIdleTime    = time.Second
)

// wssMuxBulkStream counts recent bulk relays. Each direction has one caller
// and the relay joins both directions before releasing the count.
type wssMuxBulkStream struct {
	net.Conn
	active    *atomic.Int32
	readBulk  wssMuxBulkWindow
	writeBulk wssMuxBulkWindow
	mu        sync.Mutex
	lastBulk  time.Time
	expiry    *time.Timer
}

type wssMuxBulkWindow struct {
	started time.Time
	bytes   int
}

func (s *wssMuxBulkStream) UnderlyingConn() net.Conn { return s.Conn }

func (s *wssMuxBulkStream) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	s.observe(&s.readBulk, n)
	return n, err
}

func (s *wssMuxBulkStream) Write(p []byte) (int, error) {
	n, err := s.Conn.Write(p)
	s.observe(&s.writeBulk, n)
	return n, err
}

func (s *wssMuxBulkStream) observe(window *wssMuxBulkWindow, n int) {
	if n == 0 {
		return
	}
	now := time.Now()
	if now.Sub(window.started) >= wssMuxBulkIdleTime {
		// Expire partial blocks too, so old or low-rate traffic cannot
		// accumulate into a fresh bulk observation.
		*window = wssMuxBulkWindow{started: now}
	}
	window.bytes += n
	if window.bytes < wssMuxBulkStreamBytes {
		return
	}
	window.bytes %= wssMuxBulkStreamBytes
	window.started = now
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastBulk = time.Now()
	if s.expiry == nil {
		s.active.Add(1)
		s.expiry = time.AfterFunc(wssMuxBulkIdleTime, s.expire)
	}
}

func (s *wssMuxBulkStream) expire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expiry == nil {
		return // relay already released its count
	}
	if remaining := wssMuxBulkIdleTime - time.Since(s.lastBulk); remaining > 0 {
		s.expiry.Reset(remaining)
		return
	}
	s.expiry = nil
	s.active.Add(-1)
}

func (s *wssMuxBulkStream) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expiry != nil {
		s.expiry.Stop()
		s.expiry = nil
		s.active.Add(-1)
	}
}
