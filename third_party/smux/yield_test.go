package smux

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestHybridYieldScope(t *testing.T) {
	s := stripedTestSession()
	s.config.Version = 2
	s.fanout.Store(8)
	r := writeRequest{frame: Frame{2, cmdPSH, 1, make([]byte, 4096)}}
	if s.yieldForBatch(r) {
		t.Fatal("enabled by default")
	}
	s.config.YieldForBatch = true
	for _, n := range []uint32{0, 1, 2, 4, 7, 8, 12, 16, 17, 256, 1024} {
		s.fanout.Store(n)
		if s.yieldForBatch(r) != (n >= 8 && n <= 16) {
			t.Fatal(n)
		}
	}
	s.fanout.Store(8)
	s.shaper <- r
	if s.yieldForBatch(r) {
		t.Fatal("already queued")
	}
	<-s.shaper
	for _, size := range []int{0, 1, 256, 257, 4096, 8184, 8185, 65535} {
		r.frame.data = make([]byte, size)
		if s.yieldForBatch(r) != (size > 256 && size <= 8184) {
			t.Fatal(size)
		}
	}
	r.frame.data = make([]byte, 4096)
	r.frame.cmd = cmdUPD
	if s.yieldForBatch(r) {
		t.Fatal("control")
	}
	r.frame.cmd = cmdPSH
	s.config.Version = 1
	if s.yieldForBatch(r) {
		t.Fatal("v1")
	}
}

func TestHybridYieldDelivery(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.BatchWrites = true
	cfg.YieldForBatch = true
	cfg.CompactWrites = true
	client, err := Client(hybridTestConn{a}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := Server(hybridTestConn{b}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	const n = 8
	var tx, rx [n]*Stream
	for i := range n {
		tx[i], err = client.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		rx[i], err = server.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	done := make(chan error, n*2)
	deadline := time.Now().Add(5 * time.Second)
	for i := range n {
		tx[i].SetWriteDeadline(deadline)
		rx[i].SetReadDeadline(deadline)
		go func() {
			<-start
			for seq := range 16 {
				buf := bytes.Repeat([]byte{byte(i*16 + seq)}, 4096)
				count, e := tx[i].Write(buf)
				if e != nil {
					done <- e
					return
				}
				if count != len(buf) {
					done <- io.ErrShortWrite
					return
				}
				clear(buf)
			}
			done <- nil
		}()
		go func() {
			buf := make([]byte, 4096)
			for seq := range 16 {
				if _, e := io.ReadFull(rx[i], buf); e != nil {
					done <- e
					return
				}
				if !bytes.Equal(buf, bytes.Repeat([]byte{byte(i*16 + seq)}, 4096)) {
					done <- io.ErrUnexpectedEOF
					return
				}
			}
			done <- nil
		}()
	}
	close(start)
	for range cap(done) {
		if e := <-done; e != nil {
			t.Fatal(e)
		}
	}
}

// Read only the header, then expire the write while the carrier still owns
// the payload. A caller may immediately reuse its buffer on timeout.
func TestHybridYieldTimeout(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.BatchWrites = true
	cfg.YieldForBatch = true
	s, err := Client(hybridTestConn{a}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b.SetReadDeadline(time.Now().Add(5 * time.Second))
	opened := make(chan error, 1)
	go func() { _, e := io.CopyN(io.Discard, b, 8*headerSize); opened <- e }()
	var st *Stream
	for range 8 {
		st, err = s.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
	}
	if e := <-opened; e != nil {
		t.Fatal(e)
	}
	src := bytes.Repeat([]byte{0xab}, 4096)
	want := bytes.Clone(src)
	done := make(chan writeResult, 1)
	go func() { n, e := st.Write(src); done <- writeResult{n: n, err: e} }()
	var hdr [headerSize]byte
	if _, e := io.ReadFull(b, hdr[:]); e != nil || hdr[1] != cmdPSH {
		t.Fatal(e, hdr)
	}
	if e := st.SetWriteDeadline(time.Now().Add(-time.Second)); e != nil {
		t.Fatal(e)
	}
	select {
	case res := <-done:
		if res.err != ErrTimeout || res.n != len(src) {
			t.Fatal(res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadline failed")
	}
	clear(src)
	got := make([]byte, len(src))
	if _, e := io.ReadFull(b, got); e != nil || !bytes.Equal(got, want) {
		t.Fatal("payload changed after deadline", e)
	}
	s.Close()
	if len(s.shaper) != 0 || !s.sq.IsEmpty() {
		t.Fatal("undrained")
	}
	for _, sh := range s.stripes {
		if len(sh.slots) != 0 || len(sh.small) != 0 {
			t.Fatal("payload slot retained")
		}
	}
}
