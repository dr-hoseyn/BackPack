package transport

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/backpack/backpack/config"
)

func TestWSSMuxLateLossNoticeKeepsBoundedRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX}, silentLogger())
		limit := c.maxPendingDials()
		floor := limit + 1
		atomic.StoreInt32(&c.poolConnections, int32(floor))
		starts := make(chan func(), floor)
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: floor, maxSize: floor, maxPending: limit, mux: true, adaptiveWS: true,
			open: &c.poolConnections, pending: &c.dialingConnections, taken: &c.loadConnections,
			sessionLost: c.poolLost, sessionReady: c.poolReady, dialSlotReleased: c.poolDialReleased,
			startReservedDial: func(target int) bool {
				finish, ok := c.beginPoolDial(target, limit)
				if ok {
					starts <- finish
				}
				return ok
			},
		}.maintain()
		synctest.Wait()
		defer func() {
			cancel()
			synctest.Wait()
			for len(starts) > 0 {
				(<-starts)()
			}
		}()
		// A group of physical closes decremented the live count before
		// the first closing worker delivered its loss notification.
		atomic.StoreInt32(&c.poolConnections, 0)
		c.poolLost <- struct{}{}
		synctest.Wait()
		if got := len(starts); got != limit {
			t.Fatalf("first repair started %d dials, want %d", got, limit)
		}
		c.poolLost <- struct{}{}
		synctest.Wait()
		if got := len(starts); got != limit {
			t.Fatalf("late notice changed the pending count to %d", got)
		}
		atomic.AddInt32(&c.poolConnections, 1)
		(<-starts)()
		c.poolReady <- struct{}{}
		synctest.Wait()
		if got := len(starts); got != limit {
			t.Fatalf("promotion left %d dials pending, want %d before the next tick", got, limit)
		}
	})
}
