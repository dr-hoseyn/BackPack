package smux

import (
	"io"
	"slices"
	"testing"
	"time"
)

func TestWSSMuxSenderTurn(t *testing.T) {
	s := &Session{config: DefaultConfig()}
	const large = 32752
	var bulk int
	for _, tt := range []struct {
		version int
		packed  bool
		streams uint32
		size    int
	}{
		{1, true, 4, large},
		{2, false, 4, large},
		{2, true, 1, large},
		{2, true, 4, batchBytes},
		{2, true, 4, 64},
		{2, true, 4, 0},
	} {
		s.config.Version = tt.version
		s.config.PackSmallReceiveFrames = tt.packed
		s.fanout.Store(tt.streams)
		if s.yieldAfterBulk(tt.size, &bulk) || bulk != 0 {
			t.Fatalf("unexpected sender turn for %+v", tt)
		}
	}
	for i := 1; i <= 24; i++ {
		if s.yieldAfterBulk(large, &bulk) != (i%8 == 0) {
			t.Fatalf("wrong sender turn at bulk frame %d", i)
		}
		if s.yieldAfterBulk(64, &bulk) || bulk != i%8 {
			t.Fatalf("short write changed bulk counter at frame %d", i)
		}
	}
}

type queuedSink struct {
	batchSink
	sizes []int
}

func (w *queuedSink) QueuedFrameLimit() int { return 2 * (headerSize + 1) }
func (w *queuedSink) WriteBuffers(parts [][]byte) (int, error) {
	w.sizes = append(w.sizes, len(parts)/2)
	return w.batchSink.WriteFrameBatch(parts)
}
func (w *queuedSink) WriteFrameBatch(parts [][]byte) (int, error) {
	return w.WriteBuffers(parts)
}

func TestWSSMuxJoinsReadyFramesWithoutCrossingOpenOrBudget(t *testing.T) {
	s := wssMuxCreditSession()
	wire := new(queuedSink)
	s.conn = wire
	s.sq = NewShaperQueue()
	s.chShaperPending = make(chan struct{}, 1)
	results := make(chan writeResult, 6)
	for i, cmd := range []byte{cmdPSH, cmdPSH, cmdPSH, cmdSYN, cmdPSH, cmdFIN} {
		f := newFrame(2, cmd, uint32(2*i+1))
		if cmd == cmdPSH {
			f.data = []byte{byte(i)}
		}
		s.sq.Push(writeRequest{frame: f, result: results})
	}
	s.notifyShaperPending()
	done := make(chan struct{})
	go func() { defer close(done); s.sendLoop() }()
	defer func() { close(s.die); <-done }()
	timeout := time.After(3 * time.Second)
	for _, want := range []int{1, 1, 1, 0, 1, 0} {
		select {
		case got := <-results:
			if got.err != nil || got.n != want {
				t.Fatalf("completion %+v, want %d", got, want)
			}
		case <-timeout:
			t.Fatal("queued write stalled")
		}
	}
	if !slices.Equal(wire.sizes, []int{2, 1, 1, 2}) {
		t.Fatalf("unexpected frame groups %v", wire.sizes)
	}
}

func TestWSSMuxFollowingFramesReportRefilledQueue(t *testing.T) {
	q := NewShaperQueue()
	for range maxShaperSize {
		q.Push(writeRequest{frame: newFrame(2, cmdFIN, 1)})
	}
	var dst [1]writeRequest
	if n, full := q.takeFrames(dst[:], headerSize-1, true); n != 0 || full {
		t.Fatal("reported free space without removing a frame")
	}
	if n, full := q.takeFrames(dst[:], headerSize, true); n != 1 || !full {
		t.Fatal("missed full queue transition")
	}
}

func TestWSSMuxFullQueuedBatch(t *testing.T) {
	for _, short := range []bool{false, true} {
		s := wssMuxCreditSession()
		s.sq = NewShaperQueue()
		sink := new(queuedSink)
		sink.short = short
		results := make(chan writeResult, maxBatchFrames+1)
		request := func(i int) writeRequest {
			f := newFrame(2, cmdPSH, uint32(2*i+1))
			f.data = []byte{byte(i), 1, 2}
			return writeRequest{frame: f, result: results}
		}
		for i := 1; i <= maxBatchFrames; i++ {
			s.sq.Push(request(i))
		}
		var batch queuedFrames
		err := s.writeQueued(sink, &batch, request(0), batchBytes-headerSize-3)
		var wantErr error
		if short {
			wantErr = io.ErrShortWrite
		}
		if err != wantErr || !slices.Equal(sink.sizes, []int{maxBatchFrames}) || s.sq.Len() != 1 || len(results) != maxBatchFrames {
			t.Fatalf("err=%v groups=%v queued=%d completions=%d", err, sink.sizes, s.sq.Len(), len(results))
		}
		for i := range maxBatchFrames {
			want := 3
			if short && i == maxBatchFrames-1 {
				want = 1
			}
			if got := <-results; got.n != want || got.err != wantErr {
				t.Fatalf("frame %d: %+v", i, got)
			}
			if batch.parts[2*i] != nil || batch.parts[2*i+1] != nil || batch.requests[i].frame.data != nil {
				t.Fatalf("retained frame %d", i)
			}
		}
	}
}

func TestWSSMuxShortTurnCannotStarveBulk(t *testing.T) {
	for _, prefer := range []bool{false, true} {
		q := NewShaperQueue()
		push := func(sid uint32, size int) {
			q.Push(writeRequest{frame: Frame{2, cmdPSH, sid, make([]byte, size)}})
		}
		take := func(want uint32) {
			t.Helper()
			got, ok, _ := q.popForSend(prefer)
			if !ok || got.frame.sid != want {
				t.Fatalf("prefer=%v: got stream %d, want %d", prefer, got.frame.sid, want)
			}
		}
		push(1, 32752)
		push(3, 64)
		if !prefer {
			take(1)
			take(3)
			continue
		}
		take(3)
		push(5, 64)
		// The opportunistic batch must not bypass the displaced bulk head.
		var dst [maxBatchFrames]writeRequest
		if n, _ := q.takeFrames(dst[:], batchBytes-64-headerSize, true); n != 0 {
			t.Fatal("second short stream bypassed bulk")
		}
		take(1)
		take(5)
	}
}

func TestWSSMuxKeepsControlTurns(t *testing.T) {
	q := NewShaperQueue()
	q.Push(writeRequest{frame: Frame{2, cmdPSH, 1, make([]byte, 32752)}})
	q.Push(writeRequest{frame: newFrame(2, cmdUPD, 3)})
	q.Push(writeRequest{frame: newFrame(2, cmdSYN, 5)})
	for _, want := range []uint32{1, 3, 5} {
		if got, ok, _ := q.popForSend(true); !ok || got.frame.sid != want {
			t.Fatalf("got stream %d, want %d", got.frame.sid, want)
		}
	}
}

func TestWSSMuxBulkTailKeepsItsTurn(t *testing.T) {
	for _, id := range []uint32{3, 3 + 128} { // same stream or a colliding slot
		q := NewShaperQueue()
		push := func(sid uint32, n int) { q.Push(writeRequest{frame: Frame{2, cmdPSH, sid, make([]byte, n)}}) }
		take := func(want uint32) {
			t.Helper()
			if r, ok, _ := q.popForSend(true); !ok || r.frame.sid != want {
				t.Fatalf("got stream %d, want %d", r.frame.sid, want)
			}
		}
		push(3, 32752)
		take(3)
		push(1, 32752)
		push(id, 128)
		take(1)
		take(id)
		// The next short write is eligible again.
		push(1, 32752)
		push(id, 128)
		take(id)
		take(1)
	}
}
