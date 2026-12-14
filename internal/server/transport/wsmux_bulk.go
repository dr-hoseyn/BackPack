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

// Give a long-lived stream that becomes active again a short head start.
// This is only a tie-break between otherwise idle carriers. No admission
// waits for this interval and no per-stream timer is needed.
const wssMuxResumeWindow = wssMuxBulkIdleTime / 4

var wssMuxActivityStart = time.Now()

type wssMuxBulkSample struct {
	started, last time.Duration
	bytes         int
}

// wssMuxBulkStream counts recent bulk relays. Each direction has one caller
// and the relay joins both directions before releasing the count.
type wssMuxBulkStream struct {
	net.Conn
	active      *atomic.Int32
	lastResume  *atomic.Int64
	readSample  wssMuxBulkSample
	writeSample wssMuxBulkSample
	writing     atomic.Bool
	local       wssMuxLocalWriter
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
	at := now.Sub(wssMuxActivityStart)
	if s.lastResume != nil && sample.last != 0 && at-sample.last >= wssMuxBulkIdleTime {
		// A preempted relay must not overwrite a newer observation.
		for {
			prev := s.lastResume.Load()
			if (prev != 0 && prev >= int64(at)) || s.lastResume.CompareAndSwap(prev, int64(at)) {
				break
			}
		}
	}
	sample.last = at
	// A partial sample must not persist for the lifetime of a quiet stream.
	// Keep the clock across an exact burst or renewal. A zero timestamp
	// also falls outside the window on the first observation.
	elapsed := at - sample.started
	if sample.started == 0 || elapsed >= wssMuxBulkIdleTime {
		elapsed = 0
		sample.started, sample.bytes = at, 0
	}
	sample.bytes += n
	// A return-path stall can leave only the other half of a duplex
	// transfer making progress. Renew an established relay on substantial
	// traffic in either direction, at most once per quarter window for
	// sub-burst samples. Never promote a neighbor sharing its carrier.
	burst := sample.bytes >= wssMuxBulkStreamBytes
	if !burst && (elapsed < wssMuxBulkIdleTime/4 || sample.bytes < 16<<10 || s.active.Load() == 0) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !burst {
		if s.expiry == nil {
			return
		}
		sample.bytes = 0
	} else {
		sample.bytes %= wssMuxBulkStreamBytes
	}
	sample.started = at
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
	if s.writing.Load() || s.local.writing.Load() {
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

// A slow user can stop the return direction after a successful smux Read.
// Track that write separately: either direction can finish while the other
// remains blocked. Only expire consults these flags, never the relay itself.
type wssMuxLocalWriter struct {
	net.Conn
	writing atomic.Bool
}

func (s *wssMuxBulkStream) localEndpoint(conn net.Conn) net.Conn {
	s.local.Conn = conn
	return &s.local
}

func (w *wssMuxLocalWriter) UnderlyingConn() net.Conn { return w.Conn }
func (w *wssMuxLocalWriter) PreservesWriteBatching()  {}

func (w *wssMuxLocalWriter) Write(p []byte) (int, error) {
	w.writing.Store(true)
	n, err := w.Conn.Write(p)
	w.writing.Store(false)
	return n, err
}
