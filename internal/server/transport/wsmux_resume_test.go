package transport

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestWSSMuxResumedExchangePreference(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
		candidates := []*muxQueueWaiter{first, second, quiet}
		a := wssMuxBulkStream{active: &first.bulkStreams, lastResume: &first.lastResume}
		b := wssMuxBulkStream{active: &second.bulkStreams, lastResume: &second.lastResume}
		want := func(w *muxQueueWaiter) {
			t.Helper()
			if got := chooseReadyCarrier(candidates, nil).waiter; got != w {
				t.Fatalf("got %p, want %p", got, w)
			}
		}
		a.observe(&a.writeSample, 1)
		b.observe(&b.readSample, 1)
		want(first)
		time.Sleep(wssMuxBulkIdleTime)
		// Neither empty reads nor a first reply on the opposite direction
		// are evidence that an established direction has resumed.
		a.observe(&a.writeSample, 0)
		a.observe(&a.readSample, 1)
		want(first)
		a.observe(&a.writeSample, 1)
		want(second)
		b.observe(&b.readSample, 1)
		want(quiet)
		quiet.pressure = func() int { return 1 }
		want(first)
		quiet.pressure = nil
		if got := chooseReadyCarrier(candidates[:1], nil).waiter; got != first {
			t.Fatal("only carrier was excluded")
		}
		time.Sleep(wssMuxResumeWindow / 2)
		a.observe(&a.writeSample, 16)
		want(quiet)
		time.Sleep(wssMuxResumeWindow / 2)
		want(first)
		if first.bulkStreams.Load() != 0 || second.bulkStreams.Load() != 0 {
			t.Fatal("small exchange counted as bulk")
		}
	})
}

func TestWSSMuxResumedDirectionsShareCarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
		s := wssMuxBulkStream{active: &hot.bulkStreams, lastResume: &hot.lastResume}
		s.observe(&s.writeSample, 1)
		s.observe(&s.readSample, 1)
		time.Sleep(wssMuxBulkIdleTime)
		var wg sync.WaitGroup
		wg.Go(func() { s.observe(&s.readSample, 1) })
		wg.Go(func() { s.observe(&s.writeSample, 1) })
		wg.Wait()
		if got := chooseReadyCarrier([]*muxQueueWaiter{hot, quiet}, nil).waiter; got != quiet {
			t.Fatal("resumed exchange was ignored")
		}
	})
}

func TestWSSMuxResumedExchangeBoundsProbes(t *testing.T) {
	var candidates []*muxQueueWaiter
	var probes int
	for range 128 {
		w := wsMuxWaiter(1, func() int { probes++; return 0 })
		w.lastResume.Store(int64(time.Since(wssMuxActivityStart)))
		candidates = append(candidates, w)
	}
	if got := chooseReadyCarrier(candidates, nil).waiter; got != candidates[0] || probes > 5 {
		t.Fatalf("first ready carrier %p, selected %p after %d probes", candidates[0], got, probes)
	}
}
