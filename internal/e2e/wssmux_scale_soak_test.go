package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"
)

// Opt-in: this is intentionally separate from the short TCP soak and the
// 1000-user bounded-profile benchmark. Copy this exact fixture to both refs
// when comparing revisions; it uses only public configuration and helpers.
func TestWSSMuxScaleSoak(t *testing.T) {
	if os.Getenv("BP_WSSMUX_SCALE_SOAK") == "" {
		t.Skip("set BP_WSSMUX_SCALE_SOAK=1")
	}
	setting := func(name string, fallback, low, high int) int {
		t.Helper()
		if raw := os.Getenv(name); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < low || n > high {
				t.Fatalf("%s must be in [%d,%d]", name, low, high)
			}
			return n
		}
		return fallback
	}
	count := setting("BP_WSSMUX_SOAK_USERS", 1000, 1, 25000)
	seconds := setting("BP_WSSMUX_SOAK_SECONDS", 600, 60, 7200)
	churnTickMS := setting("BP_WSSMUX_SOAK_CHURN_TICK_MS", 10, 10, 1000)
	const churnWorkers = 8
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "wssmux-scale-soak-test-token-0123456789"
	srv := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	cli := baseClientConfig("wssmux", fmt.Sprintf("127.0.0.1:%d", tunnelPort), token, nil)
	// Match the observed pool/frame/buffer shape, without production secrets.
	srv.MuxCon, cli.ConnectionPool = 512, 64
	srv.ChannelSize = 8192
	srv.MuxVersion, cli.MuxVersion = 2, 2
	srv.MaxFrameSize, cli.MaxFrameSize = 65535, 65535
	srv.MaxReceiveBuffer, cli.MaxReceiveBuffer = 32<<20, 32<<20
	srv.MaxStreamBuffer, cli.MaxStreamBuffer = 32<<20, 32<<20
	srv.Nodelay, cli.Nodelay = true, true
	cli.AggressivePool = false
	tun := runPair(t, srv, cli, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	connections := resourceIdleConnections(t, tun, count)
	self, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	resourceField, resourceLabel := "fd", "WSSMux descriptors"
	if runtime.GOOS == "windows" {
		resourceField, resourceLabel = "handles", "WSSMux process handles"
	}
	takeScaleSample := func() sample {
		if runtime.GOOS != "windows" {
			return sample{goroutines: runtime.NumGoroutine(), openFiles: wssMuxScaleFDCount()}
		}
		handles, err := self.NumFDs()
		if err != nil {
			t.Fatalf("count Windows process handles: %v", err)
		}
		return sample{goroutines: runtime.NumGoroutine(), openFiles: int(handles)}
	}
	var latencies wssMuxSoakLatencies
	runtime.GC()
	stats := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/heap/allocs:objects"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
	}
	metrics.Read(stats)
	initialBytes, initialAllocs := stats[1].Value.Uint64(), stats[2].Value.Uint64()
	initialGC, initialGCCPU := stats[3].Value.Uint64(), stats[4].Value.Float64()
	ready := takeScaleSample()
	t.Logf("SCALE_READY users=%d goroutines=%d %s=%d heap_bytes=%d", count, ready.goroutines, resourceField, ready.openFiles, stats[0].Value.Uint64())
	t.Logf("SCALE_PROFILE churn_workers=%d churn_tick_ms=%d", churnWorkers, churnTickMS)
	var ioBefore *process.IOCountersStat
	if runtime.GOOS == "linux" {
		if portRange, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
			t.Logf("SCALE_TCP ephemeral_ports=%s", strings.Join(strings.Fields(string(portRange)), "-"))
		}
		ioBefore, err = self.IOCounters()
		if err != nil {
			t.Fatal(err)
		}
	}
	cpuBefore, err := self.Times()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	var completed atomic.Int64
	errors := make(chan error, churnWorkers)
	payload := randomPayload(t, 4096)
	started := time.Now()
	for range churnWorkers {
		workers.Go(func() {
			tick := time.NewTicker(time.Duration(churnTickMS) * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					started := time.Now()
					if err := tun.roundTrip(payload); err != nil {
						errors <- err
						return
					}
					latencies.observe(time.Since(started))
					completed.Add(1)
				}
			}
		})
	}
	stop := sync.OnceFunc(func() { cancel(); workers.Wait() })
	defer stop()
	total := time.Duration(seconds) * time.Second
	logChurnInterval := func(final bool) {
		window := latencies.take()
		if !final || window.count != 0 {
			t.Logf("SCALE_CHURN_INTERVAL elapsed_s=%.3f verified=%d p50_us=%d p95_us=%d p99_us=%d over_20s=%d final=%t", time.Since(started).Seconds(), window.count, window.p50, window.p95, window.p99, window.overflow, final)
		}
	}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	deadline := time.NewTimer(total)
	defer deadline.Stop()
	var samples []sample
sampling:
	for {
		select {
		case err := <-errors:
			t.Fatalf("verified churn failed after %d transfers: %v", completed.Load(), err)
		case <-deadline.C:
			break sampling
		case <-tick.C:
			sampleStarted := time.Now()
			s := takeScaleSample()
			metrics.Read(stats)
			t.Logf("SCALE_SAMPLE elapsed_s=%.3f completed=%d goroutines=%d %s=%d heap_bytes=%d total_alloc_bytes=%d gc=%d sample_us=%d",
				time.Since(started).Seconds(), completed.Load(), s.goroutines, resourceField, s.openFiles,
				stats[0].Value.Uint64(), stats[1].Value.Uint64()-initialBytes, stats[3].Value.Uint64()-initialGC,
				time.Since(sampleStarted).Microseconds())
			logChurnInterval(false)
			if time.Since(started) >= total/4 {
				samples = append(samples, s)
			}
		}
	}
	stop()
	elapsed := time.Since(started).Seconds()
	cpuAfter, err := self.Times()
	if err != nil {
		t.Fatal(err)
	}
	metrics.Read(stats)
	select {
	case err := <-errors:
		t.Fatal(err)
	default:
	}
	if completed.Load() == 0 || len(samples) < 6 {
		t.Fatal("insufficient traffic or samples")
	}
	transfers := float64(completed.Load())
	appBytes := transfers * float64(len(payload))
	gib := appBytes / (1 << 30)
	userCPU, systemCPU := cpuAfter.User-cpuBefore.User, cpuAfter.System-cpuBefore.System
	t.Logf("SCALE_COST elapsed_s=%.3f conn_s=%.3f mbps=%.4f cpu_us_per_conn=%.2f cpu_per_gib=%.2f user_sec=%.3f sys_sec=%.3f gc_cpu_s=%.3f allocs_per_gib=%.0f",
		elapsed, transfers/elapsed, appBytes*8/(elapsed*1e6), (userCPU+systemCPU)*1e6/transfers, (userCPU+systemCPU)/gib, userCPU, systemCPU,
		stats[4].Value.Float64()-initialGCCPU, float64(stats[2].Value.Uint64()-initialAllocs)/gib)
	if ioBefore != nil {
		ioAfter, err := self.IOCounters()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("SCALE_IO read_per_gib=%.0f write_per_gib=%.0f",
			float64(ioAfter.ReadCount-ioBefore.ReadCount)/gib, float64(ioAfter.WriteCount-ioBefore.WriteCount)/gib)
	}
	// Requests that finish after the last tick still need an interval of
	// their own, since a late stall can disappear in the overall percentile.
	logChurnInterval(true)
	latency := latencies.total.stats()
	if latency.count != uint64(completed.Load()) {
		t.Fatalf("measured %d round trips, want %d verified transfers", latency.count, completed.Load())
	}
	t.Logf("SCALE_CHURN_TOTAL verified=%d p50_us=%d p95_us=%d p99_us=%d over_20s=%d", latency.count, latency.p50, latency.p95, latency.p99, latency.overflow)
	third := len(samples) / 3
	early, late := samples[:third], samples[len(samples)-third:]
	checkNoSustainedRise(t, "WSSMux goroutines", meanInt(early, func(s sample) int { return s.goroutines }), meanInt(late, func(s sample) int { return s.goroutines }), 1.30)
	if early[0].openFiles > 0 {
		checkNoSustainedRise(t, resourceLabel, meanInt(early, func(s sample) int { return s.openFiles }), meanInt(late, func(s sample) int { return s.openFiles }), 1.30)
	}
	// Verify every quiet stream, not just an arbitrary survivor.
	for i, conn := range connections {
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		want := []byte("quiet stream survived WSSMux churn")
		if _, err := conn.Write(want); err != nil {
			t.Fatalf("quiet stream %d: %v", i, err)
		}
		got := make([]byte, len(want))
		if _, err := io.ReadFull(conn, got); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("quiet stream %d corrupted or closed: %v", i, err)
		}
	}
	t.Logf("SCALE_DONE users=%d verified_churn=%d duration_s=%d quiet_users_verified=%d", count, completed.Load(), seconds, len(connections))
}

func wssMuxScaleFDCount() int {
	// Linux 6.2 and later report the descriptor count as st_size. Avoid
	// enumerating the directory during the latency measurement when possible.
	if runtime.GOOS == "linux" {
		if info, err := os.Stat("/proc/self/fd"); err == nil && info.Size() > 0 {
			return int(info.Size())
		}
	}
	return countOpenFiles()
}

func TestWSSMuxScaleDescriptorsTrackLiveFile(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires /proc/self/fd")
	}
	before := wssMuxScaleFDCount()
	if before == 0 {
		t.Skip("/proc/self/fd is unavailable")
	}
	f, err := os.Open("/dev/null")
	if err != nil {
		t.Fatal(err)
	}
	got := wssMuxScaleFDCount()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if got != before+1 {
		t.Fatalf("with one additional descriptor: count = %d, want %d", got, before+1)
	}
}

const (
	soakFastBucketWidth = 250 * time.Microsecond
	soakSlowBucketWidth = 25 * time.Millisecond
	soakFastLimit       = time.Second
	soakLatencyLimit    = 20 * time.Second
	soakFastBuckets     = int(soakFastLimit / soakFastBucketWidth)
	soakLatencyBuckets  = soakFastBuckets + int((soakLatencyLimit-soakFastLimit)/soakSlowBucketWidth)
)

// Keep latency storage bounded during long runs. Percentiles use the inclusive
// upper edge of each bucket. The final bucket counts values above 20 seconds.
type wssMuxSoakLatencies struct {
	pending [soakLatencyBuckets + 1]atomic.Uint64
	total   wssMuxSoakLatencyCounts // owned by the sampling goroutine
}

func (l *wssMuxSoakLatencies) observe(elapsed time.Duration) {
	var bucket int
	if elapsed <= soakFastLimit {
		bucket = int(max(elapsed-1, 0) / soakFastBucketWidth)
	} else {
		bucket = soakFastBuckets + int((elapsed-soakFastLimit-1)/soakSlowBucketWidth)
	}
	l.pending[min(bucket, soakLatencyBuckets)].Add(1)
}

func (l *wssMuxSoakLatencies) take() wssMuxSoakLatencyStats {
	var window wssMuxSoakLatencyCounts
	for i := range window {
		window[i] = l.pending[i].Swap(0)
		l.total[i] += window[i]
	}
	return window.stats()
}

type wssMuxSoakLatencyCounts [soakLatencyBuckets + 1]uint64

type wssMuxSoakLatencyStats struct {
	count, overflow uint64
	p50, p95, p99   int64 // microseconds
}

func (c *wssMuxSoakLatencyCounts) stats() wssMuxSoakLatencyStats {
	var count uint64
	for _, n := range c {
		count += n
	}
	if count == 0 {
		return wssMuxSoakLatencyStats{}
	}
	percentile := func(p uint64) int64 {
		left := (count*p + 99) / 100
		for i, n := range c {
			if n < left {
				left -= n
				continue
			}
			if i < soakFastBuckets {
				return (time.Duration(i+1) * soakFastBucketWidth).Microseconds()
			}
			if i < soakLatencyBuckets {
				return (soakFastLimit + time.Duration(i-soakFastBuckets+1)*soakSlowBucketWidth).Microseconds()
			}
			return -1 // the percentile exceeded the highest finite bucket
		}
		return -1
	}
	return wssMuxSoakLatencyStats{
		count: count, overflow: c[soakLatencyBuckets],
		p50: percentile(50), p95: percentile(95), p99: percentile(99),
	}
}

func TestWSSMuxSoakLatencyTracksWindowsAndTails(t *testing.T) {
	var latencies wssMuxSoakLatencies
	for range 94 {
		latencies.observe(time.Millisecond)
	}
	for range 4 {
		latencies.observe(time.Second + time.Millisecond)
	}
	latencies.observe(20 * time.Second)
	latencies.observe(20*time.Second + time.Nanosecond)
	want := wssMuxSoakLatencyStats{count: 100, overflow: 1, p50: 1000, p95: 1025000, p99: 20000000}
	if got := latencies.take(); got != want {
		t.Fatalf("first window = %+v, want %+v", got, want)
	}
	latencies.observe(21 * time.Second)
	wantOverflow := wssMuxSoakLatencyStats{count: 1, overflow: 1, p50: -1, p95: -1, p99: -1}
	if got := latencies.take(); got != wantOverflow {
		t.Fatalf("next window = %+v, want %+v", got, wantOverflow)
	}
	want.count, want.overflow, want.p99 = 101, 2, -1
	if got := latencies.total.stats(); got != want {
		t.Fatalf("cumulative stats = %+v, want %+v", got, want)
	}
}
