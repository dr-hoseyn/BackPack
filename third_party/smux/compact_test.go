package smux

import (
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"time"
)

// Saturate the shared queue while the framed sender is stuck in a real
// Write. One more admission must be cancelable without leaking payloads.
func TestHybridCompactQueue(t *testing.T) {
	if runtime.GOMAXPROCS(0) <= 2 {
		t.Skip("striped sender requires more than two processors")
	}
	c, d := net.Pipe()
	defer d.Close()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.BatchWrites = true
	cfg.CompactWrites = true
	s, e := Client(hybridTestConn{c}, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if cap(s.shaper) != maxShaperSize || len(s.stripes) != ioStripes {
		t.Fatal("wrong capacity")
	}
	next := func(i int, deadline <-chan time.Time) (chan writeResult, error) {
		return queueWriteFrame(s, Frame{2, cmdPSH, 1 + 2*uint32(i), []byte{1}}, deadline, CLSDATA, writeCancellation{})
	}
	var pending []chan writeResult
	timeout := time.After(5 * time.Second)
	first, err := next(0, timeout)
	if err != nil {
		t.Fatal(err)
	}
	pending = append(pending, first)
	// An empty channel only means the sender took the first request.
	// It can still pull more requests into that batch. Read exactly its
	// header to pin the sender in net.Pipe.Write with one byte outstanding.
	if err := d.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var header [headerSize]byte
	if _, err := io.ReadFull(d, header[:]); err != nil || header[1] != cmdPSH {
		t.Fatal("sender did not start data write", err, header)
	}
	for i := 1; i <= cap(s.shaper); i++ {
		ch, err := next(i, timeout)
		if err != nil {
			t.Fatal(i, err)
		}
		pending = append(pending, ch)
	}
	if len(s.shaper) != cap(s.shaper) {
		t.Fatal("queue not full")
	}
	if _, err := next(5000, time.After(5*time.Millisecond)); err != ErrTimeout {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() { _, e := next(5001, nil); waiting <- e }()
	s.CloseAsync()
	select {
	case <-s.chShaperDone:
	case <-timeout:
		t.Fatal("writer stuck after shutdown")
	}
	select {
	case err := <-waiting:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
	case <-timeout:
		t.Fatal("admission blocked after shutdown")
	}
	for i, ch := range pending {
		select {
		case r := <-ch:
			if r.err == nil || r.n != 0 {
				t.Fatal(i, r)
			}
		case <-timeout:
			t.Fatal("missing completion", i)
		}
	}
	for _, sh := range s.stripes {
		if len(sh.small) != 0 || len(sh.slots) != 0 {
			t.Fatal("payload retained")
		}
	}
	if len(s.shaper) > 0 || s.sq.Len() > 0 {
		t.Fatal("queue not empty")
	}
}

func TestHybridCompactHandoff(t *testing.T) {
	s := stripedTestSession()
	old := s.shaper
	var results []chan writeResult
	for i := range cap(old) {
		ch, err := queueWriteFrame[struct{}](s, Frame{2, cmdPSH, 1 + 2*uint32(i), []byte{byte(i)}}, nil, CLSDATA, writeCancellation{})
		if err != nil {
			t.Fatal(err)
		}
		results = append(results, ch)
	}
	s.writeReqLock.RLock()
	if s.growFrameQueue() {
		t.Fatal("moved queue with admission in flight")
	}
	s.writeReqLock.RUnlock()
	if s.shaper != old || len(old) != cap(old) {
		t.Fatal("lost requests on retry")
	}
	if !s.growFrameQueue() || len(old) != 0 || len(s.shaper) != len(results) || cap(s.shaper) != smallFrameSlots+maxWritePayloads {
		t.Fatal("wrong growth")
	}
	for i, ch := range results {
		r := <-s.shaper
		if r.result != ch || r.frame.sid != 1+uint32(i)*2 || r.frame.data[0] != byte(i) {
			t.Fatal("handoff reordered data", i)
		}
		s.releaseWritePayload(r.payload, r.frame.sid)
	}
	for _, sh := range s.stripes {
		if len(sh.small) != 0 {
			t.Fatal("leaked payload")
		}
	}
	s.beginClose()
	if s.growFrameQueue() {
		t.Fatal("closed session expanded")
	}
}

// Open streams while the sender is transferring requests. Guard reads of
// the channel field with the same admission lock used by real producers.
func TestHybridCompactFanout(t *testing.T) {
	if runtime.GOMAXPROCS(0) <= 2 {
		t.Skip("requires striped carrier")
	}
	c, d := net.Pipe()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.BatchWrites = true
	cfg.CompactWrites = true
	cfg.KeepAliveDisabled = true
	s, e := Client(hybridTestConn{c}, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	defer d.Close()
	go io.Copy(io.Discard, d)
	done := make(chan error, 16)
	for range cap(done) {
		go func() {
			for range 72 {
				st, err := s.OpenStream()
				if err != nil {
					done <- err
					return
				}
				st.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if n, err := st.Write([]byte("ready")); err != nil || n != 5 {
					if err == nil {
						err = io.ErrShortWrite
					}
					done <- err
					return
				}
			}
			done <- nil
		}()
	}
	end := time.After(12 * time.Second)
	for range cap(done) {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-end:
			t.Fatal("stream admission stalled")
		}
	}
	s.writeReqLock.RLock()
	n := cap(s.shaper)
	s.writeReqLock.RUnlock()
	if n != smallFrameSlots+maxWritePayloads || s.NumStreams() != 1152 {
		t.Fatal(n, s.NumStreams())
	}
}
