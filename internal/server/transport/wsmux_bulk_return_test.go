package transport

import (
	"testing"
	"testing/synctest"
	"time"
)

// After the initial burst, a download can keep delivering full 16 KiB
// records at 1 Mbit/s. A new user arrives between frame activity windows.
func TestWSSMuxSlowedDownloadAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
		carriers := []*muxQueueWaiter{hot, quiet}
		stream := wssMuxBulkStream{active: &hot.bulkStreams}
		defer stream.release()
		stream.observe(&stream.readSample, wssMuxBulkStreamBytes)
		var selected int
		for range 24 {
			stream.observe(&stream.readSample, 16<<10)
			time.Sleep(125 * time.Millisecond)
			synctest.Wait()
			if chooseReadyCarrier(carriers, nil).waiter == hot {
				selected++
			}
		}
		if selected != 0 {
			t.Errorf("selected a continuing download over an idle carrier on %d of 24 admissions", selected)
		}
		if chooseReadyCarrier(carriers[:1], nil).waiter != hot {
			t.Fatal("only carrier was excluded")
		}
		time.Sleep(wssMuxBulkIdleTime)
		synctest.Wait()
		if hot.bulkStreams.Load() != 0 || chooseReadyCarrier(carriers, nil).waiter != hot {
			t.Fatal("idle download did not expire")
		}
	})
}

func TestWSSMuxDownloadRefreshRequiresAnEstablishedStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot := wsMuxWaiter(1, nil)
		a := wssMuxBulkStream{active: &hot.bulkStreams}
		b := wssMuxBulkStream{active: &hot.bulkStreams}
		defer a.release()
		defer b.release()
		a.observe(&a.readSample, wssMuxBulkStreamBytes)
		for range 16 {
			time.Sleep(125 * time.Millisecond)
			a.observe(&a.readSample, 128)
			b.observe(&b.readSample, 16<<10)
			synctest.Wait()
			if hot.bulkStreams.Load() > 1 {
				t.Fatal("a neighboring bulk download promoted an unrelated stream")
			}
		}
		if got := hot.bulkStreams.Load(); got != 0 {
			t.Fatalf("short reads or a quiet sibling kept %d active", got)
		}
	})
}

func TestWSSMuxDownloadRefreshPreservesInitialThresholdAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot := wsMuxWaiter(1, nil)
		a := wssMuxBulkStream{active: &hot.bulkStreams}
		b := wssMuxBulkStream{active: &hot.bulkStreams}
		defer a.release()
		defer b.release()
		a.observe(&a.readSample, wssMuxBulkStreamBytes)
		// A partial sample from a different stream must neither promote it
		// nor discard bytes toward its own initial burst.
		b.observe(&b.readSample, 32<<10)
		time.Sleep(300 * time.Millisecond)
		b.observe(&b.readSample, 32<<10)
		if got := hot.bulkStreams.Load(); got != 1 {
			t.Fatalf("premature promotion: %d", got)
		}
		b.observe(&b.readSample, wssMuxBulkStreamBytes-(64<<10))
		if got := hot.bulkStreams.Load(); got != 2 {
			t.Fatalf("lost initial burst: %d", got)
		}
		a.release()
		for range 8 {
			b.observe(&b.readSample, 16<<10)
			time.Sleep(125 * time.Millisecond)
		}
		synctest.Wait()
		if got := hot.bulkStreams.Load(); got != 1 {
			t.Fatalf("expected one refreshed stream, got %d", got)
		}
		b.release()
		time.Sleep(wssMuxBulkIdleTime)
		synctest.Wait()
		if got := hot.bulkStreams.Load(); got != 0 {
			t.Fatalf("release leaked or double-decremented count: %d", got)
		}
	})
}

// A constrained return path can deliver a pair of full relay chunks in
// one idle interval without reaching the threshold for a new bulk stream.
func TestWSSMuxSparseDownloadAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
		stream := wssMuxBulkStream{active: &hot.bulkStreams}
		defer stream.release()
		candidates := []*muxQueueWaiter{hot, quiet}
		stream.observe(&stream.readSample, wssMuxBulkStreamBytes)
		for i := range 10 {
			time.Sleep(400 * time.Millisecond)
			synctest.Wait()
			if chooseReadyCarrier(candidates, nil).waiter != quiet {
				t.Fatalf("admission returned to occupied carrier before chunk %d", i+1)
			}
			stream.observe(&stream.readSample, 16<<10)
		}
		// A trickle of small reads must not hold or reacquire the hint.
		for range 4 {
			time.Sleep(400 * time.Millisecond)
			stream.observe(&stream.readSample, 1024)
		}
		synctest.Wait()
		if hot.bulkStreams.Load() != 0 || chooseReadyCarrier(candidates, nil).waiter != hot {
			t.Fatal("sparse download did not expire after falling idle")
		}
	})
}

// A delayed download may stop making progress while the same stream
// continues uploading a full 16 KiB block every 750 ms. The two relay
// writes per block must count together, even across a sample reset.
func TestWSSMuxSparseDuplexAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
		stream := wssMuxBulkStream{active: &hot.bulkStreams}
		defer stream.release()
		candidates := []*muxQueueWaiter{hot, quiet}
		stream.observe(&stream.readSample, wssMuxBulkStreamBytes)
		for i := range 6 {
			stream.observe(&stream.writeSample, 8<<10)
			stream.observe(&stream.writeSample, 8<<10)
			time.Sleep(750 * time.Millisecond)
			synctest.Wait()
			if chooseReadyCarrier(candidates, nil).waiter != quiet {
				t.Fatalf("duplex relay lost its bulk classification after block %d", i+1)
			}
		}
		// Small periodic writes must not retain or reactivate the hint.
		for range 4 {
			stream.observe(&stream.writeSample, 1024)
			time.Sleep(400 * time.Millisecond)
		}
		synctest.Wait()
		if got := hot.bulkStreams.Load(); got != 0 {
			t.Fatalf("sparse upload kept %d active", got)
		}
	})
}
