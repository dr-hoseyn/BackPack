package metrics

import (
	"context"
	"testing"
	"testing/synctest"
)

// The pool is allowed to outgrow its configured size, and from outside that is
// indistinguishable from a leak: somebody who set 8 and counts thirty sockets
// to their server cannot tell a tunnel under load from a broken one. These
// cover what has to reach the panel for that question to be answerable.

// A tunnel with no pool must report none, or every server tunnel and every
// datagram listener grows a "0 of 0" panel section for something they do not
// have.
func TestNoPoolIsReportedWhenThereIsNone(t *testing.T) {
	ClearPool()
	c := &Collector{}
	if s := c.Snapshot(); s.Pool != nil {
		t.Errorf("a pool was reported with none configured: %+v", s.Pool)
	}
}

// The configured size is what makes the live count readable, so it has to
// survive into the snapshot alongside it — a live count on its own is the
// number that looks like a leak.
func TestPoolReportsWhatItGrewFromAndWhy(t *testing.T) {
	ClearPool()
	t.Cleanup(ClearPool)

	RegisterPool(t.Context()).Report(PoolStats{Live: 19, Target: 22, Configured: 8, Mbps: 240}, nil)

	s := (&Collector{}).Snapshot()
	if s.Pool == nil {
		t.Fatal("a reported pool did not reach the snapshot")
	}
	if s.Pool.Live != 19 || s.Pool.Target != 22 || s.Pool.Configured != 8 {
		t.Errorf("pool = %+v, want live 19, target 22, configured 8", s.Pool)
	}
	if s.Pool.Mbps != 240 {
		t.Errorf("throughput = %d, want 240 — without it the growth has no explanation", s.Pool.Mbps)
	}
}

// Disconnecting clears it, so a restarted tunnel does not show the pool it had
// before it went down as though it were still open.
func TestClearingForgetsThePool(t *testing.T) {
	RegisterPool(t.Context()).Report(PoolStats{Live: 19, Target: 22, Configured: 8, Mbps: 240}, nil)
	ClearPool()

	if live, target, configured, mbps := PoolState(); live|target|configured|mbps != 0 {
		t.Errorf("stale pool state survived: live %d, target %d, configured %d, %d Mbit/s",
			live, target, configured, mbps)
	}
	if s := (&Collector{}).Snapshot(); s.Pool != nil {
		t.Errorf("a cleared pool still reached the snapshot: %+v", s.Pool)
	}
}

func TestPoolSamplesOnlyBelongToTheirActiveGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer ClearPool()
		oldCtx, cancelOld := context.WithCancel(t.Context())
		defer cancelOld()
		old := RegisterPool(oldCtx)
		oldStats := PoolStats{Live: 1, Configured: 1}
		oldData := &WSMuxDataStats{Idle: 1}
		old.Report(oldStats, oldData)

		nextCtx, cancelNext := context.WithCancel(t.Context())
		defer cancelNext()
		next := RegisterPool(nextCtx)
		next.Report(PoolStats{Live: 2, Configured: 2}, &WSMuxDataStats{Idle: 2})
		old.Report(oldStats, oldData)
		cancelOld()
		synctest.Wait()
		if snap := (&Collector{}).Snapshot(); snap.Pool == nil || snap.Pool.Live != 2 || snap.WSMuxData == nil || snap.WSMuxData.Idle != 2 {
			t.Fatalf("the old reporter replaced or cleared the new pool: %+v, %+v", snap.Pool, snap.WSMuxData)
		}
		cancelNext()
		if snap := (&Collector{}).Snapshot(); snap.Pool != nil || snap.WSMuxData != nil {
			t.Fatalf("the canceled generation is still visible: %+v, %+v", snap.Pool, snap.WSMuxData)
		}
	})
}

func TestWSMuxAdmissionCancellationOnlyClearsItsOwnSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old, cancelOld := context.WithCancel(t.Context())
		defer cancelOld()
		RegisterWSMuxAdmission(old, func() WSMuxAdmissionStats { return WSMuxAdmissionStats{Carriers: 1} })
		next, cancelNext := context.WithCancel(t.Context())
		defer cancelNext()
		RegisterWSMuxAdmission(next, func() WSMuxAdmissionStats { return WSMuxAdmissionStats{Carriers: 2} })

		cancelOld()
		synctest.Wait()
		if got := wsMuxAdmissionSnapshot(); got == nil || got.Carriers != 2 {
			t.Fatalf("old cancellation cleared the replacement source: %+v", got)
		}
		cancelNext()
		synctest.Wait()
		if got := wsMuxAdmission.Load(); got != nil {
			t.Fatal("canceled source remained registered")
		}
	})
}
