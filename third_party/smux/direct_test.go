package smux

import (
	"bytes"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestHybridDirectBatch(t *testing.T) {
	s := stripedTestSession()
	var dst [vectorLimit]writeRequest
	for i := range 5 {
		s.shaper <- writeRequest{frame: Frame{2, cmdPSH, uint32(2*i + 1), make([]byte, 4096)}, seq: uint32(i)}
	}
	if n := s.directBatch(<-s.shaper, dst[:]); n != 3 || len(s.shaper) != 2 || !s.sq.IsEmpty() {
		t.Fatalf("batch=%d queued=%d", n, len(s.shaper))
	}
	for i, r := range dst[:3] {
		if r.seq != uint32(i) {
			t.Fatal(i, r.seq)
		}
	}
	if n := s.directBatch(<-s.shaper, dst[:]); n != 2 || len(s.shaper) != 0 {
		t.Fatal(n)
	}
	for i, r := range dst[:2] {
		if r.seq != uint32(i+3) {
			t.Fatal(i, r.seq)
		}
	}
}

type shortDirectWriter struct{}

func (shortDirectWriter) WriteFrameBatch(parts [][]byte) (int, error) {
	return len(parts[0]) + len(parts[1]) + len(parts[2]) + 9, nil
}

func TestHybridDirectShortWrite(t *testing.T) {
	s := stripedTestSession()
	var dst [vectorLimit]writeRequest
	var results []chan writeResult
	for i := range 3 {
		body := bytes.Repeat([]byte{byte(i + 1)}, 4096)
		ch, err := queueWriteFrame[struct{}](s, Frame{2, cmdPSH, uint32(i*2 + 1), body}, nil, CLSDATA, writeCancellation{})
		if err != nil {
			t.Fatal(err)
		}
		clear(body)
		results = append(results, ch)
	}
	if n := s.directBatch(<-s.shaper, dst[:]); n != 3 {
		t.Fatal(n)
	}
	for i, r := range dst[:3] {
		if r.frame.data[0] != byte(i+1) {
			t.Fatal("payload alias")
		}
	}
	var v frameVectors
	if err := s.writeVectors(shortDirectWriter{}, &v, dst[:3]); err != io.ErrShortWrite {
		t.Fatal(err)
	}
	for i, n := range []int{4096, 9, 0} {
		select {
		case r := <-results[i]:
			if r.n != n || r.err != io.ErrShortWrite {
				t.Fatal(i, r)
			}
		default:
			t.Fatal("missing completion", i)
		}
		if dst[i].payload != nil || dst[i].frame.data != nil || dst[i].result != nil {
			t.Fatal("retained request")
		}
	}
	for _, p := range v.parts {
		if p != nil {
			t.Fatal("retained vector")
		}
	}
	for _, sh := range s.stripes {
		if len(sh.slots)+len(sh.small) != 0 {
			t.Fatal("retained slot")
		}
	}
}

func TestHybridDirectFallback(t *testing.T) {
	for _, bad := range []Frame{{2, cmdPSH, 1, make([]byte, 512)}, {2, cmdPSH, 129, make([]byte, 512)}, {2, cmdUPD, 5, nil}, {2, cmdFIN, 3, nil}, {2, cmdPSH, 7, make([]byte, batchBytes)}} {
		s := stripedTestSession()
		var dst [vectorLimit]writeRequest
		for i, f := range []Frame{{2, cmdPSH, 1, make([]byte, 512)}, {2, cmdPSH, 3, make([]byte, 1024)}, bad} {
			s.shaper <- writeRequest{frame: f, seq: uint32(i), class: CLSDATA}
		}
		if n := s.directBatch(<-s.shaper, dst[:]); n != 0 || s.sq.Len() != 3 || len(s.shaper) != 0 {
			t.Fatal(n, bad.cmd)
		}
		for i := range 3 {
			r, ok, _ := s.sq.pop()
			if !ok || r.seq != uint32(i) || dst[i].frame.data != nil {
				t.Fatal("order or retention", i, r.seq)
			}
		}
	}
}

type autoTestWire struct {
	hybridTestConn
	flag *atomic.Bool
}

func (w autoTestWire) WriteFrameBatch(parts [][]byte) (int, error) {
	w.flag.Store(!w.flag.Load())
	return w.hybridTestConn.WriteFrameBatch(parts)
}
func (w autoTestWire) WriteOwnedFrame(header, storage []byte) (int, error) {
	defer clear(storage)
	return w.WriteFrameBatch([][]byte{header, storage[FrameHeadroom:]})
}
func TestHybridAutoDelivery(t *testing.T)   { testHybridDelivery(t, true) }
func TestHybridDirectDelivery(t *testing.T) { testHybridDelivery(t, false) }
func testHybridDelivery(t *testing.T, auto bool) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.BatchWrites = true
	cfg.CompactWrites = true
	cfg.DirectBatch = true
	cfg.KeepAliveDisabled = true
	var wire io.ReadWriteCloser = hybridTestConn{a}
	if auto {
		cfg.DirectBatch = false
		cfg.DelayedWrites = new(atomic.Bool)
		cfg.YieldForBatch = true
		wire = autoTestWire{hybridTestConn{a}, cfg.DelayedWrites}
	}
	c, err := Client(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	d, err := Server(hybridTestConn{b}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const count = 8
	start := make(chan struct{})
	done := make(chan error, 2*count)
	until := time.Now().Add(5 * time.Second)
	for i := range count {
		tx, err := c.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		rx, err := d.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		tx.SetDeadline(until)
		rx.SetDeadline(until)
		for _, write := range []bool{false, true} {
			go func() {
				<-start
				for j := range 24 {
					size := []int{512, 4096, 1024, 8184, 64, 8192}[(i+j)%6]
					pattern := bytes.Repeat([]byte{byte(i*24 + j)}, size)
					if write {
						n, e := tx.Write(pattern)
						clear(pattern)
						if e != nil {
							done <- e
							return
						}
						if n != size {
							done <- io.ErrShortWrite
							return
						}
					} else {
						buf := make([]byte, size)
						if _, e := io.ReadFull(rx, buf); e != nil {
							done <- e
							return
						}
						if !bytes.Equal(buf, pattern) {
							done <- io.ErrUnexpectedEOF
							return
						}
					}
				}
				done <- nil
			}()
		}
	}
	close(start)
	for range cap(done) {
		if e := <-done; e != nil {
			t.Fatal(e)
		}
	}
}

// Pin a single write, then release it only after four data frames have
// queued. Three fit in a direct batch. Close with that batch on the wire
// and one more request still in the admission channel.
func TestHybridDirectShutdown(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.BatchWrites = true
	cfg.CompactWrites = true
	cfg.DirectBatch = true
	cfg.KeepAliveDisabled = true
	s, err := Client(hybridTestConn{a}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	until := time.Now().Add(5 * time.Second)
	if err := b.SetReadDeadline(until); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(time.Until(until))
	send := func(id uint32) chan writeResult {
		ch, e := queueWriteFrame(s, Frame{2, cmdPSH, id, make([]byte, 4096)}, deadline, CLSDATA, writeCancellation{})
		if e != nil {
			t.Fatal(e)
		}
		return ch
	}
	read := func(n int) {
		if _, err := io.ReadFull(b, make([]byte, n)); err != nil {
			t.Fatal(err)
		}
	}
	first := send(1)
	read(headerSize)
	pending := []chan writeResult{send(3), send(5), send(7), send(9)}
	read(4096 + headerSize)
	if len(s.shaper) != 1 || !s.sq.IsEmpty() {
		t.Fatal("expected a direct batch of three frames")
	}
	s.CloseAsync()
	select {
	case <-s.chShaperDone:
	case <-deadline:
		t.Fatal("sender stuck on shutdown")
	}
	for i, ch := range append([]chan writeResult{first}, pending...) {
		select {
		case r := <-ch:
			if i == 0 && (r.n != 4096 || r.err != nil) || i > 0 && (r.n != 0 || r.err == nil) {
				t.Fatal(i, r)
			}
		case <-deadline:
			t.Fatal("missing completion", i)
		}
	}
	if len(s.shaper) != 0 || !s.sq.IsEmpty() {
		t.Fatal("requests retained")
	}
	for _, sh := range s.stripes {
		if len(sh.slots)+len(sh.small) != 0 {
			t.Fatal("payload retained")
		}
	}
}
