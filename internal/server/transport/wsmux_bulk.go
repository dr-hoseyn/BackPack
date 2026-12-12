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

type wssMuxBulkSample struct {
	started time.Time
	bytes   int
}

// wssMuxBulkStream counts recent bulk relays. Each direction has one caller
// and the relay joins both directions before releasing the count.
type wssMuxBulkStream struct {
	net.Conn
	active      *atomic.Int32
	readSample  wssMuxBulkSample
	writeSample wssMuxBulkSample
	writing     atomic.Bool
	mu          sync.Mutex
	lastBulk    time.Time
	expiry      *time.Timer
}

func (s *wssMuxBulkStream) UnderlyingConn() net.Conn { return s.Conn }

func (s *wssMuxBulkStream) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	s.observe(&s.readSample, n)
	return n, err
}

func (s *wssMuxBulkStream) ReadCoalesced(p []byte) (int, error) {
	if reader, ok := s.Conn.(interface{ ReadCoalesced([]byte) (int, error) }); ok {
		n, err := reader.ReadCoalesced(p)
		s.observe(&s.readSample, n)
		return n, err
	}
	return s.Read(p)
}

func (s *wssMuxBulkStream) Write(p []byte) (int, error) {
	// One relay writer owns this direction. A stalled write cannot
	// refresh either the frame sample or the completed-byte sample.
	s.writing.Store(true)
	n, err := s.Conn.Write(p)
	s.writing.Store(false)
	s.observe(&s.writeSample, n)
	return n, err
}

func (s *wssMuxBulkStream) observe(sample *wssMuxBulkSample, n int) {
	if n == 0 {
		return
	}
	now := time.Now()
	// A partial sample must not persist for the lifetime of a quiet stream.
	if sample.bytes == 0 || now.Sub(sample.started) >= wssMuxBulkIdleTime {
		sample.started, sample.bytes = now, 0
	}
	sample.bytes += n
	if sample.bytes < wssMuxBulkStreamBytes {
		return
	}
	sample.started, sample.bytes = now, sample.bytes%wssMuxBulkStreamBytes
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.After(s.lastBulk) {
		s.lastBulk = now
	}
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
	// Preserve only an already established bulk classification. The
	// waiter remains eligible when no quieter carrier can serve a user.
	if s.writing.Load() {
		s.expiry.Reset(wssMuxBulkIdleTime)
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
