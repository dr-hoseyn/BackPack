package smux

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func TestShaperQueueMatchesSchedulingModel(t *testing.T) {
	const steps = 3000
	for seed := range int64(24) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			rank := rng.Perm(steps)
			base := ^uint32(0) - uint32(steps/2)
			sq := NewShaperQueue()

			// A slice models the original insertion order and a cursor tracks
			// the next stream. A linear scan over absolute sequence ranks
			// chooses requests without depending on the heap or wrap comparator.
			var active []uint32
			queued := make(map[uint32][]writeRequest)
			popped := make([]bool, steps)
			next, count, pushes, pops := 0, 0, 0, 0
			activations, deactivations, maxDepth := 0, 0, 0
			var stepsOnEachSide [2]int

			checkCount := func(step int) {
				t.Helper()
				if got := sq.Len(); got != count || sq.IsEmpty() != (count == 0) {
					t.Fatalf("step %d: Len=%d IsEmpty=%t, want count %d", step, got, sq.IsEmpty(), count)
				}
			}
			checkPop := func(step int) {
				t.Helper()
				got, ok := sq.Pop()
				if len(active) == 0 {
					if ok {
						t.Fatalf("step %d: empty queue returned sid=%d seq=%d", step, got.frame.sid, got.seq)
					}
					return
				}

				sid := active[next]
				requests := queued[sid]
				best := 0
				for i, req := range requests {
					want := requests[best]
					if req.class < want.class || (req.class == want.class && req.seq-base < want.seq-base) {
						best = i
					}
				}
				want := requests[best]
				if !ok || got.frame.sid != sid || got.class != want.class || got.seq != want.seq ||
					got.result != want.result || !slices.Equal(got.frame.data, want.frame.data) {
					t.Fatalf("step %d: got (ok=%t sid=%d class=%d seq=%d), want (sid=%d class=%d seq=%d)",
						step, ok, got.frame.sid, got.class, got.seq, sid, want.class, want.seq)
				}
				if index := got.seq - base; popped[index] {
					t.Fatalf("step %d: sequence %d returned twice", step, got.seq)
				} else {
					popped[index] = true
				}
				pops++
				count--

				if len(requests) == 1 {
					delete(queued, sid)
					active = slices.Delete(active, next, next+1)
					deactivations++
				} else {
					queued[sid] = slices.Delete(requests, best, best+1)
					next++
				}
				if next == len(active) {
					next = 0
				}
			}

			for step := range steps {
				// Alternate between building backlogs and draining them.
				pushChance := 26
				if step%128 < 64 {
					pushChance = 78
				}
				if rng.Intn(100) >= pushChance {
					checkPop(step)
					checkCount(step)
					continue
				}

				sid := uint32(1024 + rng.Intn(11))
				if rng.Intn(3) == 0 {
					sid = 1024 // build a deeper backlog than the other streams
				}
				class := CLSDATA
				if rng.Intn(4) == 0 {
					class = CLSCTRL
				}
				seq := base + uint32(rank[pushes])
				if seq >= base {
					stepsOnEachSide[0]++
				} else {
					stepsOnEachSide[1]++
				}
				req := writeRequest{
					class:  class,
					frame:  Frame{sid: sid, data: []byte{byte(rank[pushes])}},
					seq:    seq,
					result: make(chan writeResult, 1),
				}
				pushes++
				if len(queued[sid]) == 0 {
					active = append(active, sid)
					activations++
				}
				queued[sid] = append(queued[sid], req)
				maxDepth = max(maxDepth, len(queued[sid]))
				count++
				sq.Push(req)
				checkCount(step)
			}
			for step := steps; count > 0; step++ {
				checkPop(step)
				checkCount(step)
			}
			checkPop(steps + pops)
			if pushes != pops || activations != deactivations {
				t.Fatalf("drain mismatch: pushes=%d pops=%d activations=%d deactivations=%d",
					pushes, pops, activations, deactivations)
			}
			if activations <= 11 || maxDepth <= 16 || stepsOnEachSide[0] == 0 || stepsOnEachSide[1] == 0 {
				t.Fatalf("insufficient coverage: activations=%d max depth=%d requests on each side of wrap=%v",
					activations, maxDepth, stepsOnEachSide)
			}
		})
	}
}

func TestShaperQueuePoolClearsDrainedStream(t *testing.T) {
	const depth = 32
	// A sync.Pool may discard entries, including during race-instrumented
	// runs. Inspect an entry only after reacquiring ownership.
	for range 64 {
		sq := NewShaperQueue()
		for i := range depth {
			sq.Push(writeRequest{
				class:  CLSDATA,
				frame:  Frame{sid: 1, data: []byte{byte(i)}},
				seq:    uint32(i),
				result: make(chan writeResult, 1),
			})
			sq.Push(writeRequest{frame: Frame{sid: 2}, seq: uint32(i)})
		}
		retired := sq.streams[1]
		for range 2*depth - 1 {
			if _, ok := sq.Pop(); !ok {
				t.Fatal("queue drained before the first stream retired")
			}
		}
		entry := shaperStreamPool.Get().(*shaperStream)
		reacquired := entry == retired
		if reacquired {
			if len(entry.requests) != 0 || entry.next != nil {
				t.Fatal("pool retained queued requests or a link to an active stream")
			}
			for i, req := range entry.requests[:cap(entry.requests)] {
				if req.frame.data != nil || req.result != nil {
					t.Fatalf("pool retained the payload or result channel in slot %d", i)
				}
			}
		}
		shaperStreamPool.Put(entry)
		if _, ok := sq.Pop(); !ok || !sq.IsEmpty() {
			t.Fatal("queue did not drain after the other stream retired")
		}
		if reacquired {
			return
		}
	}
	t.Fatal("could not reacquire a retired stream to inspect its backing storage")
}
