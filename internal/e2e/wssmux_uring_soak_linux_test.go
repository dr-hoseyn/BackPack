//go:build linux && (amd64 || arm64)

package e2e

import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
	"golang.org/x/sys/unix"
	"golang.org/x/time/rate"
)

func TestWSSMuxIOUringSoak(t *testing.T) {
	raw := os.Getenv("BP_WSSMUX_URING_SOAK_DURATION")
	if raw == "" {
		t.Skip("set BP_WSSMUX_URING_SOAK_DURATION to run the socket I/O comparison")
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration < 15*time.Second {
		t.Fatalf("invalid duration %q", raw)
	}
	mode := os.Getenv("BP_WSSMUX_IO_URING")
	baseline := network.WSMuxIOUringSnapshot()
	t.Cleanup(func() { checkWSMuxIOUringDrain(t, baseline) })
	t.Setenv("BP_WSSMUX_BOUNDED", "1")
	tun, _ := resourceTunnel(t)
	resourceIdleConnections(t, tun, 1000)

	const offeredMbps = 150
	payload := randomPayload(t, 1<<20)
	limiter := rate.NewLimiter(rate.Limit(offeredMbps*1e6/8), 64<<10)
	bulkOp := func() error { return resourceOfferedRoundTrip(tun, payload, limiter) }
	probeOp := func() error { return tun.roundTrip(payload[:128]) }
	bulkReport := make([]uringSoakReport, 8)
	probeReport := uringSoakReport{latency: make([]uint64, 200001)}
	var liveBytes, liveProbeFailures atomic.Uint64
	var workers sync.WaitGroup

	var before unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	end := start.Add(duration)
	for i := range bulkReport {
		workers.Go(func() {
			runUringSoakWorker(end, 0, bulkOp, &bulkReport[i], &liveBytes, uint64(len(payload)))
		})
	}
	workers.Go(func() {
		runUringSoakWorker(end, 20*time.Millisecond, probeOp, &probeReport, &liveProbeFailures, 0)
	})
	finished := make(chan struct{})
	go func() { workers.Wait(); close(finished) }()

	tick := time.NewTicker(min(30*time.Second, duration/3))
	defer tick.Stop()
	var samples []sample
running:
	for {
		select {
		case <-finished:
			break running
		case <-tick.C:
			s := takeSample()
			samples = append(samples, s)
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			t.Logf("URING_SOAK_SAMPLE mode=%s elapsed_s=%.1f verified_bytes=%d probe_errors=%d goroutines=%d fd=%d heap_bytes=%d",
				mode, time.Since(start).Seconds(), liveBytes.Load(), liveProbeFailures.Load(), s.goroutines, s.openFiles, m.HeapAlloc)
		}
	}
	elapsed := time.Since(start)
	var after unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &after); err != nil {
		t.Fatal(err)
	}
	var bulkAttempts, bulkFailures uint64
	for _, report := range bulkReport {
		bulkAttempts += report.attempts
		bulkFailures += report.failures
		if report.firstError != nil {
			t.Errorf("bulk transfer: %v", report.firstError)
		}
	}
	if probeReport.firstError != nil {
		t.Errorf("fresh connection: %v", probeReport.firstError)
	}
	verified := liveBytes.Load()
	if verified == 0 || probeReport.attempts == probeReport.failures || bulkAttempts == 0 {
		t.Fatal("no verified bulk or fresh-connection traffic")
	}
	now := network.WSMuxIOUringSnapshot()
	netpoll, uring := now.Netpoll-baseline.Netpoll, now.Uring-baseline.Uring
	switch mode {
	case "0", "":
		if netpoll == 0 || uring != 0 {
			t.Errorf("netpoll mode used %d Go sockets and %d ring sockets", netpoll, uring)
		}
	case "1":
		if netpoll != 0 || uring == 0 {
			t.Errorf("io_uring mode used %d Go sockets and %d ring sockets", netpoll, uring)
		}
	case "mixed":
		if netpoll == 0 || uring == 0 {
			t.Errorf("mixed mode used %d Go sockets and %d ring sockets", netpoll, uring)
		}
	default:
		t.Errorf("unexpected socket mode %q", mode)
	}
	if mode != "" && mode != "0" && now.Completed == baseline.Completed {
		t.Error("ring mode produced no completions")
	}
	cpu := float64(after.Utime.Nano()-before.Utime.Nano()+after.Stime.Nano()-before.Stime.Nano()) / 1e9
	t.Logf("URING_SOAK mode=%s elapsed_s=%.3f offered_mbps=%d goodput_mbps=%.3f cpu_s_per_gib=%.3f p99_us=%d peak_rss_kib=%d probe_attempts=%d probe_errors=%d connection_error_rate=%.8f bulk_attempts=%d bulk_errors=%d netpoll_sockets=%d uring_sockets=%d ring_completions=%d",
		mode, elapsed.Seconds(), offeredMbps, float64(verified)*8/elapsed.Seconds()/1e6, cpu/(float64(verified)/(1<<30)),
		probeReport.p99().Microseconds(), after.Maxrss, probeReport.attempts, probeReport.failures,
		float64(probeReport.failures)/float64(probeReport.attempts), bulkAttempts, bulkFailures, netpoll, uring, now.Completed-baseline.Completed)
	if len(samples) >= 9 {
		third := len(samples) / 3
		steady, late := samples[third:2*third], samples[len(samples)-third:]
		checkNoSustainedRise(t, "socket I/O goroutines", meanInt(steady, func(s sample) int { return s.goroutines }), meanInt(late, func(s sample) int { return s.goroutines }), 1.3)
		checkNoSustainedRise(t, "socket I/O descriptors", meanInt(steady, func(s sample) int { return s.openFiles }), meanInt(late, func(s sample) int { return s.openFiles }), 1.3)
	}
}

const uringProbeBucket = 100 * time.Microsecond

type uringSoakReport struct {
	attempts, failures uint64
	firstError         error
	latency            []uint64 // 100 µs buckets through twenty seconds, then overflow.
}

func (r *uringSoakReport) p99() time.Duration {
	rank := ((r.attempts-r.failures)*99 + 99) / 100
	var cumulative uint64
	for bucket, n := range r.latency {
		cumulative += n
		if cumulative >= rank {
			return time.Duration(bucket+1) * uringProbeBucket
		}
	}
	return 0
}

func runUringSoakWorker(end time.Time, interval time.Duration, op func() error, report *uringSoakReport, progress *atomic.Uint64, payloadBytes uint64) {
	for started := time.Now(); started.Before(end); started = time.Now() {
		report.attempts++
		if err := op(); err != nil {
			report.failures++
			if report.firstError == nil {
				report.firstError = err
			}
			if payloadBytes == 0 {
				progress.Add(1)
			}
		} else if payloadBytes == 0 {
			bucket := min(time.Since(started)/uringProbeBucket, time.Duration(len(report.latency)-1))
			report.latency[bucket]++
		} else {
			progress.Add(payloadBytes)
		}
		if interval > 0 {
			time.Sleep(interval)
		}
	}
}

func checkWSMuxIOUringDrain(t *testing.T, before network.WSMuxIOUringStats) {
	t.Helper()
	var details string
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		after := network.WSMuxIOUringSnapshot()
		opened, closed := after.Uring-before.Uring, after.Closed-before.Closed
		submitted, completed := after.Submitted-before.Submitted, after.Completed-before.Completed
		details = fmt.Sprintf("opened=%d closed=%d submitted=%d completed=%d", opened, closed, submitted, completed)
		if opened == closed && submitted == completed {
			t.Logf("URING_DRAIN %s", details)
			return
		}
	}
	t.Errorf("io_uring did not drain: %s", details)
}
