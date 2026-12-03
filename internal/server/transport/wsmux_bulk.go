package transport

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtaci/smux"
)

const (
	wssMuxBulkStreamBytes = 256 << 10
	wssMuxBulkIdleTime    = time.Second
)

// wssMuxBulkStream counts recent bulk relays. Each direction has one caller
// and the relay joins both directions before releasing the count.
type wssMuxBulkStream struct {
	*smux.Stream
	active       *atomic.Int32
	readBytes    int
	writtenBytes int
	mu           sync.Mutex
	lastBulk     time.Time
	expiry       *time.Timer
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
	*total += n
	if *total < wssMuxBulkStreamBytes {
		return
	}
	*total %= wssMuxBulkStreamBytes
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastBulk = time.Now()
	if s.expiry == nil {
		s.active.Add(1)
		wanTimerStart()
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
		wanRescheduled.Add(1)
		s.expiry.Reset(remaining)
		return
	}
	s.expiry = nil
	s.active.Add(-1)
	wanActive.Add(-1)
}

func (s *wssMuxBulkStream) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expiry != nil {
		s.expiry.Stop()
		s.expiry = nil
		s.active.Add(-1)
	wanActive.Add(-1)
	}
}
