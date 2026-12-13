package smux

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type batchSink struct {
	bytes.Buffer
	calls int
	short bool
}

func (w *batchSink) Close() error { return nil }
func (w *batchSink) Write(b []byte) (int, error) {
	w.calls++
	if w.short {
		b = b[:len(b)-2]
	}
	return w.Buffer.Write(b)
}

func TestBatchReportsPartialPayloadAndReleasesEveryRequest(t *testing.T) {
	for _, short := range []bool{false, true} {
		sink := &batchSink{short: short}
		s := &Session{config: DefaultConfig(), conn: sink}
		a, b := make(chan writeResult, 1), make(chan writeResult, 1)
		data := defaultAllocator.Get(3)
		copy(*data, "one")
		s.writePayloads.Add(1)
		req := []writeRequest{
			{frame: Frame{2, cmdPSH, 1, *data}, result: a, payload: data},
			s.windowUpdateRequest(3, 123),
			{frame: Frame{2, cmdPSH, 5, []byte("two")}, result: b},
		}
		err := s.writeBatch(make([]byte, batchBytes), req)
		if short != errors.Is(err, io.ErrShortWrite) || sink.calls != 1 || s.writePayloads.Load() != 0 {
			t.Fatal(err, sink.calls, s.writePayloads.Load())
		}
		first, last := <-a, <-b
		if first.n != 3 || first.err != err || last.err != err || last.n != map[bool]int{true: 1, false: 3}[short] {
			t.Fatal(first, last)
		}
		raw := sink.Bytes()
		if string(raw[8:11]) != "one" || raw[12] != cmdUPD || updHeader(raw[19:27]).Consumed() != 123 || rawHeader(raw[27:35]).StreamID() != 5 {
			t.Fatal(raw)
		}
		for _, r := range req {
			if r.result != nil || r.frame.data != nil || r.payload != nil {
				t.Fatal("retained request")
			}
		}
	}
}

func TestBatchRespectsRoundRobinAndRecordBoundary(t *testing.T) {
	q := NewShaperQueue()
	var batch [maxBatchFrames]writeRequest
	for _, sid := range []uint32{1, 1, 3, 5} {
		r := writeRequest{frame: newFrame(2, cmdPSH, sid)}
		if sid == 5 {
			r.frame.data = make([]byte, batchBytes)
		}
		q.Push(r)
	}
	n, _ := q.takeBatch(batch[:])
	if n != 2 || batch[0].frame.sid != 1 || batch[1].frame.sid != 3 {
		t.Fatal(n, batch[0].frame.sid, batch[1].frame.sid)
	}
	n, _ = q.takeBatch(batch[:])
	if n != 1 || batch[0].frame.sid != 5 {
		t.Fatal("oversized frame did not progress")
	}
	n, _ = q.takeBatch(batch[:])
	if n != 1 || batch[0].frame.sid != 1 || !q.IsEmpty() {
		t.Fatal("last frame missing")
	}
}

func TestBatchAndSingleDequeueReportFullTransition(t *testing.T) {
	q := NewShaperQueue()
	var batch [maxBatchFrames]writeRequest
	fill := func() {
		for q.Len() < maxShaperSize {
			empty := q.IsEmpty()
			if wake := q.Push(writeRequest{frame: newFrame(2, cmdNOP, 1)}); wake != empty {
				t.Fatalf("wake=%v on push to empty=%v queue", wake, empty)
			}
		}
	}
	fill()
	if n, full := q.takeBatch(batch[:]); n != len(batch) || !full || q.Len() != maxShaperSize-n {
		t.Fatalf("first batch n=%d full=%v remaining=%d", n, full, q.Len())
	}
	if _, ok, full := q.pop(); !ok || full {
		t.Fatalf("after batch ok=%v full=%v", ok, full)
	}
	fill()
	if _, ok, full := q.pop(); !ok || !full {
		t.Fatalf("after refill ok=%v full=%v", ok, full)
	}
	for !q.IsEmpty() {
		if n, full := q.takeBatch(batch[:]); n == 0 || full {
			t.Fatalf("draining batch n=%d full=%v", n, full)
		}
	}
	if !q.Push(writeRequest{frame: newFrame(2, cmdNOP, 1)}) {
		t.Fatal("missing wakeup after drain")
	}
}
