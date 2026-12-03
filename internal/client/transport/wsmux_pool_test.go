package transport

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestWSSMuxGrowthRequiresSustainedLoadAndCPUHeadroom(t *testing.T) {
	for _, tt := range []struct {
		name                                      string
		eligible, sampled, pressure, rate, demand bool
		want                                      bool
	}{
		{name: "connection demand alone", eligible: true, sampled: true, demand: true},
		{name: "uncongested high-rate carrier", eligible: true, sampled: true, rate: true},
		{name: "high CPU or spare capacity", sampled: true, pressure: true, rate: true, demand: true},
		{name: "persistently queued TCP", eligible: true, sampled: true, pressure: true, want: true},
		{name: "high throughput with sustained server demand", eligible: true, sampled: true, rate: true, demand: true, want: true},
		{name: "throughput fallback without TCP telemetry", eligible: true, rate: true, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var g wssMuxPoolGrowth
			for i := 1; i <= 4; i++ {
				got := g.sustained(tt.eligible, tt.sampled, tt.pressure, tt.rate, tt.demand)
				if want := tt.want && i == 3; got != want {
					t.Fatalf("interval %d: grow = %v, want %v", i, got, want)
				}
			}
			g.sustained(false, tt.sampled, tt.pressure, tt.rate, tt.demand)
			if g.sustained(tt.eligible, tt.sampled, tt.pressure, tt.rate, tt.demand) {
				t.Fatal("an interruption did not reset the sustained-load window")
			}
		})
	}
}

func TestWSSMuxCPUHeadroomRequiresValidSamples(t *testing.T) {
	var cpu wssMuxCPU
	now := time.Now()
	capacity := float64(runtime.GOMAXPROCS(0))
	if cpu.sample(now, 0) {
		t.Fatal("baseline alone reported headroom")
	}
	if cpu.sample(now.Add(time.Second), capacity) {
		t.Fatal("saturated CPU reported headroom")
	}
	if !cpu.sample(now.Add(2*time.Second), capacity*1.5) {
		t.Fatal("half utilized CPU did not report headroom")
	}
	if cpu.sample(now.Add(3*time.Second), 0) {
		t.Fatal("a decreasing CPU counter reported headroom")
	}
}

func TestWSSMuxCarrierFlappingCannotKeepWarmupDialing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var open, pending, taken int32
		lost, ready := make(chan struct{}, 1), make(chan struct{}, 1)
		var attempts atomic.Int32
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 2, maxSize: 2, mux: true,
			open: &open, pending: &pending, taken: &taken, sessionLost: lost, sessionReady: ready,
			spawn: func(fn func()) { fn() },
			dial:  func() { attempts.Add(1) },
		}.maintain()
		synctest.Wait()
		lost <- struct{}{}
		synctest.Wait()
		before := attempts.Load()
		for range 8 {
			ready <- struct{}{}
			lost <- struct{}{}
			synctest.Wait()
		}
		if extra := attempts.Load() - before; extra != 0 {
			t.Fatalf("repeated carrier events launched %d extra dials before the next tick", extra)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if repairs := attempts.Load() - before; repairs != 2 {
			t.Fatalf("the next tick launched %d repairs, want 2", repairs)
		}
	})
}
