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
			s.windowUpdateRequest(3, 123, uint32(s.config.MaxStreamBuffer)),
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

func (w *batchSink) WriteFrameBatch(parts [][]byte) (int, error) {
	return w.Write(bytes.Join(parts, nil))
}

func TestHybridVectorPayloads(t *testing.T) {
	for _, short := range []bool{false, true} {
		sink := &batchSink{short: short}
		s := &Session{config: DefaultConfig(), payloadSlots: make(chan struct{}, 1)}
		s.payloadSlots <- struct{}{}
		a, b := make(chan writeResult, 1), make(chan writeResult, 1)
		data := defaultAllocator.Get(3)
		copy(*data, "one")
		req := []writeRequest{
			{frame: Frame{2, cmdPSH, 1, *data}, result: a, payload: data},
			s.windowUpdateRequest(3, 123, uint32(s.config.MaxStreamBuffer)),
			{frame: Frame{2, cmdPSH, 5, []byte("two")}, result: b},
		}
		var v frameVectors
		err := s.writeVectors(sink, &v, req)
		if short != errors.Is(err, io.ErrShortWrite) || sink.calls != 1 || len(s.payloadSlots) != 0 {
			t.Fatal(err, sink.calls, len(s.payloadSlots))
		}
		first, last := <-a, <-b
		if first.n != 3 || first.err != err || last.err != err || last.n != map[bool]int{true: 1, false: 3}[short] {
			t.Fatal(first, last)
		}
		raw := sink.Bytes()
		if string(raw[8:11]) != "one" || raw[12] != cmdUPD || updHeader(raw[19:27]).Consumed() != 123 || rawHeader(raw[27:35]).StreamID() != 5 {
			t.Fatal(raw)
		}
		for _, p := range v.parts {
			if p != nil {
				t.Fatal("retained slice")
			}
		}
		for _, r := range req {
			if r.result != nil || r.frame.data != nil || r.payload != nil {
				t.Fatal("retained request")
			}
		}
	}
}

func TestHybridPayloadBudget(t *testing.T) {
	s := &Session{payloadSlots: make(chan struct{}, maxWritePayloads), die: make(chan struct{}), chSocketWriteError: make(chan struct{})}
	for range maxWritePayloads {
		if err := reserveWritePayload[struct{}](s, 0, 1, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	closed := make(chan struct{})
	close(closed)
	if err := reserveWritePayload(s, 0, 1, closed, nil); err != ErrTimeout {
		t.Fatal(err)
	}
	if err := reserveWritePayload[struct{}](s, 0, 1, nil, closed); err != io.ErrClosedPipe {
		t.Fatal(err)
	}
	s.releaseWritePayload(defaultAllocator.Get(1), 0)
	if err := reserveWritePayload[struct{}](s, 0, 1, nil, nil); err != nil {
		t.Fatal(err)
	}
	s.socketWriteError = io.ErrUnexpectedEOF
	close(s.chSocketWriteError)
	if err := reserveWritePayload[struct{}](s, 0, 1, nil, nil); err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
	if len(s.payloadSlots) != maxWritePayloads {
		t.Fatal("budget changed")
	}
}

func TestHybridFullVector(t *testing.T) {
	var v frameVectors
	sink := &batchSink{}
	sess := &Session{config: DefaultConfig()}
	requests := make([]writeRequest, vectorLimit)
	for i := range requests {
		requests[i].frame = Frame{2, cmdPSH, uint32(i*2 + 1), []byte{byte(i)}}
	}
	if err := sess.writeVectors(sink, &v, requests); err != nil {
		t.Fatal(err)
	}
	if sink.calls != 1 || sink.Len() != vectorLimit*(headerSize+1) {
		t.Fatal(sink.calls, sink.Len())
	}
	for i := range requests {
		b := sink.Bytes()[i*(headerSize+1):]
		if rawHeader(b[:headerSize]).StreamID() != uint32(2*i+1) || b[headerSize] != byte(i) {
			t.Fatal(i)
		}
	}
	for _, p := range v.parts {
		if p != nil {
			t.Fatal("retained payload")
		}
	}
}

type vectorBatchSink struct {
	batchSink
	cause error
}

func (w *vectorBatchSink) WriteFrameBatch(parts [][]byte) (int, error) {
	n, err := w.Write(bytes.Join(parts, nil))
	if w.cause != nil {
		return n, w.cause
	}
	return n, err
}

func TestBatchVectorsAccountForPartialWrites(t *testing.T) {
	for _, tc := range []struct {
		short       bool
		cause, want error
		last        int
	}{{false, nil, nil, 3}, {true, nil, io.ErrShortWrite, 1}, {true, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF, 1}} {
		sink := &vectorBatchSink{cause: tc.cause}
		sink.short = tc.short
		s := &Session{config: DefaultConfig()}
		first, last := make(chan writeResult, 1), make(chan writeResult, 1)
		data := defaultAllocator.Get(3)
		copy(*data, "one")
		s.writePayloads.Add(1)
		req := []writeRequest{
			{frame: Frame{2, cmdPSH, 1, *data}, result: first, payload: data},
			s.windowUpdateRequest(3, 123, uint32(s.config.MaxStreamBuffer)),
			{frame: Frame{2, cmdPSH, 5, []byte("two")}, result: last},
		}
		var v frameVectors
		err := s.writeVectors(sink, &v, req)
		if err != tc.want || sink.calls != 1 || s.writePayloads.Load() != 0 {
			t.Fatal(err, sink.calls, s.writePayloads.Load())
		}
		a, b := <-first, <-last
		if a.n != 3 || a.err != tc.want || b.n != tc.last || b.err != tc.want {
			t.Fatal(a, b)
		}
		raw := sink.Bytes()
		if string(raw[8:11]) != "one" || raw[12] != cmdUPD || updHeader(raw[19:27]).Consumed() != 123 || rawHeader(raw[27:35]).StreamID() != 5 {
			t.Fatal(raw)
		}
		for _, part := range v.parts {
			if part != nil {
				t.Fatal("retained vector payload")
			}
		}
		for _, r := range req {
			if r.result != nil || r.frame.data != nil || r.payload != nil {
				t.Fatal("retained request")
			}
		}
	}
}
