package smux

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestHybridFairShortTurn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		q := NewShaperQueue()
		q.preferShort = enabled
		push := func(sid uint32, size int) { q.Push(writeRequest{frame: Frame{2, cmdPSH, sid, make([]byte, size)}}) }
		var out [16]writeRequest
		take := func(sid uint32) {
			t.Helper()
			n, _ := q.takeBatch(out[:])
			if n != 1 || out[0].frame.sid != sid {
				t.Fatalf("enabled %v got %d from %d want %d", enabled, n, out[0].frame.sid, sid)
			}
		}
		for i := range 64 {
			push(1, 65536)
			push(3, 64)
			if enabled {
				take(3)
				push(5, 64)
				take(1)
				take(5)
			} else {
				take(1)
				take(3)
			}
			if !q.IsEmpty() || q.beforeNext != nil || q.tail != nil {
				t.Fatalf("leak at %d", i)
			}
		}
	}
}
func TestHybridShortRingOrdering(t *testing.T) {
	q := NewShaperQueue()
	q.preferShort = true
	for _, sid := range []uint32{1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21} {
		for seq := range 3 {
			n := 65535
			if sid%4 == 3 {
				n = 128
			}
			q.Push(writeRequest{class: CLSDATA, seq: uint32(seq), frame: Frame{2, cmdPSH, sid, make([]byte, n)}})
		}
	}
	var dst [1]writeRequest
	seen := map[uint32]int{}
	for range 33 {
		if n, _ := q.takeBatch(dst[:]); n != 1 {
			t.Fatal("stalled")
		}
		r := dst[0]
		if seen[r.frame.sid] != int(r.seq) {
			t.Fatal("stream order", r.frame.sid, r.seq)
		}
		seen[r.frame.sid]++
	}
	if !q.IsEmpty() || len(seen) != 11 || q.tail != nil {
		t.Fatal("queue corruption")
	}
}
func TestHybridCreditGrowth(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.MaxReceiveBuffer = 4 << 20
	cfg.MaxStreamBuffer = 900000
	cfg.GrowReceiveWindow = true
	sess := &Session{config: cfg, payloadSlots: make(chan struct{}, 1), bucket: 4 << 20}
	s := newStream(3, 65535, sess)
	now := time.Unix(1, 0)
	for i, want := range []uint32{262144, 524288, 524288, 524288, 900000} {
		if i == 2 {
			sess.bucket = 1
		}
		if i == 3 {
			sess.bucket = 4 << 20
			now = now.Add(time.Second)
		}
		s.growCredit(s.receiveCredit(), now)
		now = now.Add(time.Millisecond)
		if s.receiveCredit() != want || s.windowUpdateThreshold != want/2 {
			t.Fatalf("step %d got %d", i, s.receiveCredit())
		}
	}
	cfg.MaxStreamBuffer = 65536
	if newStream(5, 65535, sess).receiveCredit() != 65536 {
		t.Fatal("small configured cap")
	}
}

type hybridTestConn struct{ net.Conn }

func (c hybridTestConn) WriteFrameBatch(parts [][]byte) (int, error) {
	return c.Write(bytes.Join(parts, nil))
}
func TestHybridAdaptiveFlow(t *testing.T) {
	c, d := net.Pipe()
	defer c.Close()
	defer d.Close()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.BatchWrites = true
	cfg.AsyncWindowUpdates = true
	cfg.GrowReceiveWindow = true
	cfg.PreferShortWrites = true
	cfg.MaxStreamBuffer = 1 << 20
	cfg.MaxReceiveBuffer = 4 << 20
	a, e := Client(hybridTestConn{c}, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	b, e := Server(hybridTestConn{d}, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	x, e := a.OpenStream()
	if e != nil {
		t.Fatal(e)
	}
	y, e := b.AcceptStream()
	if e != nil {
		t.Fatal(e)
	}
	x.SetDeadline(time.Now().Add(8 * time.Second))
	y.SetDeadline(time.Now().Add(8 * time.Second))
	data := bytes.Repeat([]byte("window-test"), 320000)
	done := make(chan error, 1)
	go func() { _, e := x.Write(data); done <- e }()
	dst := make([]byte, len(data))
	if _, e = io.ReadFull(y, dst); e != nil {
		t.Fatal(e)
	}
	if e = <-done; e != nil || !bytes.Equal(dst, data) {
		t.Fatal("copy", e)
	}
}
