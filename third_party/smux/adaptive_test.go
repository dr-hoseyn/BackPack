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
func TestHybridBulkStart(t *testing.T) {
	for _, tc := range []struct {
		read, cap, free, want int
	}{
		{64, 32 << 20, 32 << 20, initialPeerWindow},
		{batchBytes - 1, 32 << 20, 32 << 20, initialPeerWindow},
		{batchBytes, 32 << 20, 32 << 20, 2 << 20},
		{65535, 1 << 20, 32 << 20, 1 << 20},
		{65535, 32 << 20, 1, initialPeerWindow},
		{65535, 65536, 32 << 20, 65536},
	} {
		sess := stripedTestSession()
		sess.config.Version = 2
		sess.config.GrowReceiveWindow = true
		sess.config.MaxReceiveBuffer = 32 << 20
		sess.config.MaxStreamBuffer = tc.cap
		sess.bucket = int32(tc.free)
		s := newStream(3, 65535, sess)
		s.incr = uint32(tc.read)
		s.advanceCredit()
		if s.receiveCredit() != uint32(tc.want) || s.windowUpdateThreshold != uint32(tc.want/2) || s.incr != 0 {
			t.Fatalf("%+v got window %d threshold %d", tc, s.receiveCredit(), s.windowUpdateThreshold)
		}
	}
}

func TestHybridTinyBatch(t *testing.T) {
	s := stripedTestSession()
	var dst [vectorLimit]writeRequest
	var results []chan writeResult
	for i := range vectorLimit {
		f := Frame{2, cmdPSH, 1 + 2*uint32(i), bytes.Repeat([]byte{byte(i)}, smallFrameLimit)}
		ch, err := queueWriteFrame[struct{}](s, f, nil, CLSDATA, writeCancellation{})
		if err != nil {
			t.Fatal(err)
		}
		results = append(results, ch)
		clear(f.data)
	}
	n := s.tinyBatch(<-s.shaper, dst[:])
	if n != batchBytes/(headerSize+smallFrameLimit) || len(s.shaper) != vectorLimit-n || !s.sq.IsEmpty() {
		t.Fatal("size", n)
	}
	for i, r := range dst[:n] {
		if r.frame.sid != 1+uint32(i)*2 || !bytes.Equal(r.frame.data, bytes.Repeat([]byte{byte(i)}, smallFrameLimit)) {
			t.Fatal("ownership", i)
		}
	}
	if err := s.finishBatch(dst[:n], n*(smallFrameLimit+headerSize), headerSize+5, nil); err != io.ErrShortWrite {
		t.Fatal(err)
	}
	s.discardPendingWrites(io.ErrClosedPipe)
	for i, ch := range results {
		want := io.ErrShortWrite
		if i >= n {
			want = io.ErrClosedPipe
		}
		select {
		case r := <-ch:
			if r.err != want || (i == 0 && r.n != 5) || (i != 0 && r.n != 0) {
				t.Fatal(i, r)
			}
		default:
			t.Fatal("missing completion", i)
		}
		if len(ch) != 0 || dst[i].payload != nil || dst[i].result != nil {
			t.Fatal("retained", i)
		}
	}
	for _, sh := range s.stripes {
		if len(sh.small) != 0 {
			t.Fatal("payload slot leaked")
		}
	}
}

func TestHybridTinyFallback(t *testing.T) {
	for _, bad := range []Frame{
		{2, cmdFIN, 3, nil}, {2, cmdUPD, 5, nil}, {2, cmdPSH, 3, []byte{2}},
		{2, cmdPSH, 4097, []byte{2}}, {2, cmdPSH, 7, make([]byte, smallFrameLimit+1)},
	} {
		s := stripedTestSession()
		var dst [vectorLimit]writeRequest
		for i, f := range []Frame{{2, cmdPSH, 1, []byte{1}}, {2, cmdPSH, 3, []byte{1}}, bad} {
			s.shaper <- writeRequest{class: CLSDATA, seq: uint32(i), frame: f}
		}
		if s.tinyBatch(<-s.shaper, dst[:]) != 0 || s.sq.Len() != 3 || len(s.shaper) != 0 {
			t.Fatal("lost fallback", bad.sid)
		}
		for i := range 3 {
			if dst[i].frame.data != nil {
				t.Fatal("stale payload", i)
			}
			r, ok, _ := s.sq.pop()
			if !ok || int(r.seq) != i {
				t.Fatal("order", i, r.seq)
			}
		}
	}
}

// Hold a real framed send in net.Pipe while Close wakes the remaining
// producers. A queued write can still belong to the sender after timeout.
func TestHybridTinyShutdown(t *testing.T) {
	c, d := net.Pipe()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.BatchWrites = true
	cfg.PreferShortWrites = true
	cfg.KeepAliveDisabled = true
	s, err := Client(hybridTestConn{c}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defer d.Close()
	// Consume open frames only. Every data write will block until Close.
	opened := make(chan error, 1)
	go func() { _, e := io.CopyN(io.Discard, d, 256*headerSize); opened <- e }()
	var streams []*Stream
	for range 256 {
		st, e := s.OpenStream()
		if e != nil {
			t.Fatal(e)
		}
		streams = append(streams, st)
	}
	if e := <-opened; e != nil {
		t.Fatal(e)
	}
	if s.fanout.Load() != 256 {
		t.Fatal("fanout disabled")
	}
	done := make(chan error, len(streams))
	for _, st := range streams {
		go func() {
			st.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_, e := st.Write([]byte("queued"))
			done <- e
		}()
	}
	end := time.Now().Add(3 * time.Second)
	for len(s.shaper) < 32 && time.Now().Before(end) {
		time.Sleep(time.Millisecond)
	}
	if len(s.shaper) < 32 {
		t.Fatal("no backlog")
	}
	s.Close()
	for range streams {
		select {
		case e := <-done:
			if e == nil {
				t.Fatal("unexpected success")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("blocked writer")
		}
	}
	if len(s.shaper) != 0 || !s.sq.IsEmpty() || s.fanout.Load() != 0 {
		t.Fatal("pending after shutdown")
	}
	for _, sh := range s.stripes {
		if len(sh.small) != 0 {
			t.Fatal("reservation leaked")
		}
	}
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
