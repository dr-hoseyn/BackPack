package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Set by the temporary Linux instrumentation build used in CI.
var wssMuxStressLockTiming = func() func() int64 { return func() int64 { return -1 } }

func TestWSSMuxBidirectionalStress(t *testing.T) {
	if os.Getenv("BP_WSSMUX_STRESS") != "1" {
		t.Skip("requires a disposable network namespace and netem")
	}
	if os.Getenv("BP_ASYMMETRIC_NETNS") != "1" {
		t.Fatal("run the test in the dedicated workflow network namespace")
	}
	loss := os.Getenv("BP_WSSMUX_STRESS_LOSS")
	if loss != "0%" && loss != "0.1%" && loss != "0.01%" && loss != "1%" {
		t.Fatalf("invalid loss %q", loss)
	}
	duration := 30 * time.Minute
	if value := os.Getenv("BP_WSSMUX_STRESS_DURATION"); value != "" {
		var err error
		duration, err = time.ParseDuration(value)
		if err != nil || duration < 20*time.Second {
			t.Fatalf("invalid duration %q", value)
		}
	}
	const poolSize = 128
	soakUsers := stressSoakUsers(t)
	stop := make(chan struct{})
	var stopping sync.Once
	stopBulk := func() { stopping.Do(func() { close(stop) }) }
	defer stopBulk()
	var traffic [8]stressTraffic
	for i := range traffic {
		traffic[i].backendResult = make(chan error, 1)
	}
	// Cleanup runs in reverse order. Even on fatal exits the backend must
	// finish logging and join every handler before stderr is restored.
	tunnelPort, entryPort := freePort(t), freePort(t)
	trace := prepareWANTrace(t, entryPort, os.Getenv("BP_WSSMUX_STRESS_TRACE"))
	backend := startStressBackend(t, stop, &traffic)
	const token = "wssmux-duplex-stress-fixture"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backend, token)
	client := baseClientConfig("wssmux", fmt.Sprintf("127.0.0.1:%d", tunnelPort), token, nil)
	configureBoundedWSMux(server, client)
	if os.Getenv("BP_WSSMUX_STRESS_AUTO_MUX") == "1" {
		server.MuxVersion, client.MuxVersion = 0, 0
	}
	client.ConnectionPool, client.WSMuxMaxSessions = poolSize, poolSize
	// Keep one traced listener for all admissions, including churn.
	t.Setenv("BP_WSSMUX_TRACE_STAGES", "1")
	if soakUsers > 0 {
		server.MuxCon = max(server.MuxCon, (2*soakUsers+poolSize-1)/poolSize)
	}
	legacyLink := os.Getenv("BP_WSSMUX_STRESS_LATE_MTU") == "1"
	if !legacyLink {
		configureAsymmetricLink(t)
	}
	tun := runPair(t, server, client, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	users := warmWANPool(t, tun, trace, poolSize)
	var ports []int
	for port := range users {
		ports = append(ports, port)
	}
	slices.Sort(ports)
	victims := ports[poolSize/2:]
	if os.Getenv("BP_WSSMUX_STRESS_EQUAL_RTT") == "1" {
		victims = nil
	}
	t.Logf("STRESS_PATH normal_carriers=%d delayed_carriers=%d configured_mux_version=%d", poolSize-len(victims), len(victims), server.MuxVersion)
	if legacyLink {
		configureAsymmetricLink(t)
	}
	quiet := openStressSoakUsers(t, tun.Entry, trace.Name(), soakUsers)
	if soakUsers > 0 && len(victims) == 0 {
		t.Fatal("mixed soak requires both paths")
	}
	configureAsymmetricPath(t, tunnelPort, victims, "stress", "42")

	profile := os.Getenv("BP_WSSMUX_STRESS_PROFILE")
	if profile != "" {
		if soakUsers == 0 {
			t.Fatal("stress profiles require a mixed soak")
		}
		// Start the rate test on the ordinary path so its pre-cut
		// traffic is identical to the default mixed workload.
		if profile != "return-rate" {
			setStressSoakPath(t, 0, loss)
		}
	}
	// Use one delayed carrier outside the failure targets. Its sparse
	// requests must keep making progress through a backlogged response.
	const rateWorker = 6
	var bulk sync.WaitGroup
	defer func() {
		stopBulk()
		// Close before joining even if a worker never finished its handshake.
		for _, conn := range users {
			conn.Close()
		}
		bulk.Wait()
	}()
	var bulkPorts [len(traffic)]int
	var bulkResults [len(traffic)]error
	for i := range traffic {
		port := ports[i*poolSize/len(traffic)]
		bulkPorts[i] = port
		conn := users[port]
		bulk.Go(func() {
			if err := startStressClient(conn, byte(i)); err != nil {
				bulkResults[i] = fmt.Errorf("start: %w", err)
				return
			}
			interval := stressBulkInterval
			if profile == "return-rate" && i == rateWorker {
				interval = 750 * time.Millisecond
			}
			bulkResults[i] = runStressDuplex(conn, stop, 1, &traffic[i].down, interval)
		})
	}
	waitWSSMuxRecoveryCondition(t, 12*time.Second, "verified traffic in both directions on every bulk carrier", func() bool {
		for i := range traffic {
			if traffic[i].up.verified.Load() == 0 || traffic[i].down.verified.Load() == 0 {
				return false
			}
		}
		return true
	})
	var initialReceived, initialUp, initialDown int64
	for i := range traffic {
		initialReceived += traffic[i].up.received.Load() + traffic[i].down.received.Load()
		initialUp += traffic[i].up.verified.Load()
		initialDown += traffic[i].down.verified.Load()
	}

	var before unix.Rusage
	var initialMem runtime.MemStats
	if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&initialMem)
	soakStats := stressSoakMetrics()
	var initialRetrans uint64
	if soakUsers > 0 {
		initialRetrans = stressSoakTCPRetransmissions(t)
	}
	sample := func() (int, int, runtime.MemStats) {
		if soakUsers > 0 {
			// A full descriptor listing and ReadMemStats perturb the load
			// measurably once the process has around 100,000 sockets.
			metrics.Read(soakStats)
			return runtime.NumGoroutine(), wssMuxScaleFDCount(), runtime.MemStats{
				HeapAlloc: soakStats[0].Value.Uint64(), TotalAlloc: soakStats[1].Value.Uint64(),
				Mallocs: soakStats[2].Value.Uint64(), NumGC: uint32(soakStats[3].Value.Uint64()),
			}
		}
		fds, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Error(err)
		}
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		return runtime.NumGoroutine(), len(fds), mem
	}
	peakG, peakFD, readyMem := sample()
	readyG, readyFD := peakG, peakFD
	peakHeap := readyMem.HeapAlloc
	readLockP99 := wssMuxStressLockTiming()
	traceStart := stressOffset(t, trace)
	recoveryIDs := make(map[uint64]bool)
	start := time.Now()
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		watchStressBulk(t, traffic[:], bulkPorts[:], tunnelPort, entryPort, backend, soakUsers > 0, stop)
	}()
	defer func() {
		stopBulk()
		<-watchDone
	}()
	carrierCutPhase := 2
	cutPort := ports[1]
	cutPorts := make(map[int]bool)
	known := make(map[int]bool)
	for _, port := range ports {
		known[port] = true
	}
	cuts := map[int][2]time.Time{}
	var failures []wanProbe
	var snapshotAfter atomic.Int64
	var count int
	extended := os.Getenv("BP_WSSMUX_STRESS_COMPARE") == "1" || soakUsers > 0
	concurrencyByPhase := [4]int{8, 16, 32, 64}
	var churnLatencies, liveLatencies, dialLatencies, exchangeLatencies wssMuxSoakLatencies
	probeDone := make(chan struct{})
	if extended {
		// Hold offered load constant across the 20-minute mark.
		// Put the deliberate cut early so it does not mask that window.
		concurrencyByPhase = [4]int{32, 32, 32, 32}
		carrierCutPhase = 1
		go func() {
			defer close(probeDone)
			// Keep one stream on the normal route and leave the other
			// non-bulk users silent until final verification.
			tick := time.NewTicker(time.Second)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					now := time.Now()
					if err := wssmuxRecoveryEcho(users[ports[2]], []byte("persistent probe")); err != nil {
						t.Errorf("persistent stream at %s: %v", time.Since(start), err)
						return
					}
					elapsed := time.Since(now)
					liveLatencies.observe(elapsed)
					if elapsed >= 100*time.Millisecond {
						t.Logf("STRESS_PERSISTENT_SLOW carrier=%d started_ms=%.3f elapsed_ms=%.3f", ports[2], float64(now.Sub(start))/1e6, float64(elapsed)/1e6)
					}
				}
			}
		}()
	} else {
		close(probeDone)
	}
	defer func() { stopBulk(); <-probeDone }()
	var lastTraffic int64
	var lastTick time.Duration
	logInterval := func() {
		var usage unix.Rusage
		if err := unix.Getrusage(unix.RUSAGE_SELF, &usage); err != nil {
			t.Error(err)
		}
		var verified int64
		for i := range traffic {
			verified += traffic[i].up.verified.Load() + traffic[i].down.verified.Load()
		}
		now := time.Since(start)
		bytes := verified - initialUp - initialDown
		g, fd, mem := sample()
		peakG, peakFD, peakHeap = max(peakG, g), max(peakFD, fd), max(peakHeap, mem.HeapAlloc)
		short, persistent := churnLatencies.take(), liveLatencies.take()
		cpu := float64(usage.Utime.Nano()-before.Utime.Nano()+usage.Stime.Nano()-before.Stime.Nano()) / 1e9
		if soakUsers > 0 {
			t.Logf("STRESS_SOAK_WINDOW elapsed_s=%.3f conn_s=%.2f verified_churn=%d p50_us=%d p95_us=%d p99_us=%d persistent_count=%d persistent_p50_us=%d persistent_p95_us=%d persistent_p99_us=%d goodput_mbps=%.3f cpu_s=%.3f retrans=%d rss_bytes=%d heap_bytes=%d goroutines=%d fd=%d",
				now.Seconds(), float64(short.count)/(now-lastTick).Seconds(), short.count, short.p50, short.p95, short.p99, persistent.count, persistent.p50, persistent.p95, persistent.p99,
				stressMbps(bytes-lastTraffic, now-lastTick), cpu, stressSoakTCPRetransmissions(t)-initialRetrans, stressSoakRSS(t), mem.HeapAlloc, g, fd)
		} else {
			t.Logf("STRESS_INTERVAL elapsed_s=%.3f verified_churn=%d p50_us=%d p95_us=%d p99_us=%d persistent_count=%d persistent_p50_us=%d persistent_p95_us=%d persistent_p99_us=%d goodput_mbps=%.3f cpu_s=%.3f heap_bytes=%d rss_peak_kib=%d alloc_bytes=%d gc_cycles=%d gc_pause_ns=%d goroutines=%d fd=%d",
				now.Seconds(), short.count, short.p50, short.p95, short.p99, persistent.count, persistent.p50, persistent.p95, persistent.p99,
				stressMbps(bytes-lastTraffic, now-lastTick), cpu,
				mem.HeapAlloc, usage.Maxrss, mem.TotalAlloc-initialMem.TotalAlloc, mem.NumGC-initialMem.NumGC, mem.PauseTotalNs-initialMem.PauseTotalNs, g, fd)
		}
		lastTraffic, lastTick = bytes, now
	}
	socketLog := os.Getenv("BP_WSSMUX_STRESS_SOCKETS")
	sampleSockets := func() {
		if socketLog == "" {
			return
		}
		filter := stressSocketFilter(tunnelPort, entryPort, os.Getenv("BP_WSSMUX_STRESS_CARRIER_ONLY") == "1")
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		sockets, err := exec.CommandContext(ctx, "ss", "-Htinm", "state", "established", filter).CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("socket snapshot: %v", err)
		}
		counters, err := os.ReadFile("/proc/net/snmp")
		if err != nil {
			t.Fatal(err)
		}
		line := fmt.Appendf(nil, "elapsed_s=%.3f\n%s\n%s\n", time.Since(start).Seconds(), sockets, counters)
		f, err := os.OpenFile(socketLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := f.Write(line)
		if err := errors.Join(writeErr, f.Close()); err != nil {
			t.Fatal(err)
		}
	}
	nextSocketSample := start.Add(30 * time.Second)
	sampleSockets()
	var generator *net.Dialer
	if os.Getenv("BP_WSSMUX_STRESS_DIAL_RANGE") == "1" {
		generator = &net.Dialer{Timeout: 2 * time.Second, Control: stressDialRange}
		t.Log("STRESS_GENERATOR per_socket_port_range=1")
	}
	var liftRate func()
	for phase, concurrency := range concurrencyByPhase {
		if phase == 3 && liftRate != nil {
			liftRate()
		}
		phaseEnd := start.Add(time.Duration(phase+1) * duration / 4)
		if soakUsers > 0 && phase > 0 {
			// Exercises a path transition while the same bulk and persistent
			// streams remain open. The next phase restores the selected loss.
			setStressSoakPath(t, phase, loss)
		}
		var restore func()
		if phase == 0 && profile == "blackout" {
			restore = stressCarrierImpairment(t, tunnelPort, ports[4:12], profile)
		} else if phase == 1 && profile == "return-rate" {
			liftRate = stressCarrierImpairment(t, tunnelPort, []int{bulkPorts[rateWorker]}, profile)
		}
		var handoff stressHandoff
		results := make([][]wanProbe, concurrency)
		counts := make([]int, concurrency)
		done, stopChurn := startStressChurn(t.Context(), concurrency, phaseEnd, func(ctx context.Context, worker int) time.Duration {
			request := fmt.Appendf(nil, "stress-%d-%d-%d", phase, worker, counts[worker])
			var retain func(net.Conn, time.Time) bool
			if handoff.active.Load() {
				// Keep the unique probe payload. A length prefix permits the
				// backend to distinguish the next record on this same socket.
				request = append([]byte{0xfd, byte(len(request))}, request...)
				retain = handoff.retain
			}
			p := runWANProbeWithHandoff(ctx, tun.Entry, request, generator, retain)
			counts[worker]++
			if p.err != nil {
				results[worker] = append(results[worker], p)
				// Capture both ends of all carriers at the first timeout in
				// a burst. Avoid dumping tens of thousands of local users.
				next := snapshotAfter.Load()
				if os.IsTimeout(p.err) && p.ended.UnixNano() >= next && snapshotAfter.CompareAndSwap(next, p.ended.Add(3*time.Second).UnixNano()) {
					limit, cancel := context.WithTimeout(ctx, 2*time.Second)
					filter := stressSocketFilter(tunnelPort, entryPort, true)
					out, err := exec.CommandContext(limit, "ss", "-Htinm", filter).CombinedOutput()
					cancel()
					fmt.Fprintf(trace, "STRESS_TIMEOUT_SOCKET port=%d end_us=%d tunnel=%d err=%v\n%s\n", p.port, p.ended.UnixMicro(), tunnelPort, err, out)
				}
			} else {
				elapsed := p.ended.Sub(p.at)
				churnLatencies.observe(elapsed)
				dialLatencies.observe(p.dial)
				exchangeLatencies.observe(elapsed - p.dial)
			}
			if extended && time.Since(start)%(2*time.Minute) >= 15*time.Second {
				return 125 * time.Millisecond
			}
			return 20 * time.Millisecond
		})
		defer stopChurn() // t.Fatal while cutting or recovering a carrier
		if restore != nil {
			time.Sleep(2600 * time.Millisecond)
			restore()
		}
		cut := phase == carrierCutPhase || (soakUsers > 0 && phase > 0)
		if cut {
			// Remove an idle long-lived carrier during churn. Bulk stays on
			// its original eight carriers and must keep making progress.
			target := cutPort
			if soakUsers > 0 {
				if phase == 2 {
					target = ports[poolSize/2+1]
				} else if phase == 3 {
					target = ports[3]
				}
			}
			targets := []int{target}
			if os.Getenv("BP_WSSMUX_STRESS_DOUBLE_CUT") == "1" {
				targets = append(targets, ports[5+phase*2])
			}
			slot := phase * 2
			filter := []string{"-K", "sport", "=", strconv.Itoa(tunnelPort), "("}
			for i, port := range targets {
				cutPorts[port] = true
				if err := wssmuxEchoWithin(users[port], stressSegment(slot+i, 0), 3*time.Second); err != nil {
					t.Fatalf("prefix on carrier %d: %v", port, err)
				}
				if i != 0 {
					filter = append(filter, "or")
				}
				filter = append(filter, "dport", "=", strconv.Itoa(port))
			}
			offset := stressOffset(t, trace)
			// A replacement may serve its first (and only) probe while we are
			// still waiting for the other registration or restoring users.
			handoff.active.Store(true)
			defer handoff.stop() // also close retained peers on t.Fatal
			cutAt := time.Now()
			t.Logf("STRESS_CARRIER_CUT elapsed_s=%.3f carrier=%d targets=%v", cutAt.Sub(start).Seconds(), target, targets)
			asymmetricCommand(t, "ss", append(filter, ")")...)
			cutDone := time.Now()
			for _, port := range targets {
				cuts[port] = [2]time.Time{cutAt, cutDone}
				if err := wssmuxRecoveryEcho(users[port], []byte("cut-check")); !stressDisconnect(err) {
					t.Errorf("unexpected result on cut carrier %d: %v", port, err)
				}
			}
			quiet.recover(t, tun.Entry, trace, targets, cutAt, offset, recoveryIDs, known, slot, &handoff, done)
			handoff.stop()
		}
		tick := time.NewTicker(5 * time.Second)
	phaseLoop:
		for {
			select {
			case <-tick.C:
				logInterval()
				if time.Now().After(nextSocketSample) {
					sampleSockets()
					nextSocketSample = nextSocketSample.Add(30 * time.Second)
				}
			case <-done:
				break phaseLoop
			}
		}
		tick.Stop()
		stopChurn()
		phaseCount, phaseFailures := 0, 0
		for i, result := range results {
			failures = append(failures, result...)
			for _, probe := range result {
				if errors.Is(probe.err, errWANProbeMismatch) {
					t.Errorf("churn probe on source port %d: %v", probe.port, probe.err)
				}
			}
			phaseCount += counts[i]
			phaseFailures += len(result)
		}
		count += phaseCount
		t.Logf("STRESS_PHASE admissions=%d probes=%d failures=%d", concurrency, phaseCount, phaseFailures)
		if phaseCount == 0 {
			t.Errorf("no churn at concurrency %d", concurrency)
		}
		allowedFailures := 0
		if cut {
			// A fresh probe can share the carrier being cut.
			allowedFailures = 1
		}
		if phaseFailures > allowedFailures {
			t.Errorf("concurrency %d: %d of %d churn probes failed, want at most %d",
				concurrency, phaseFailures, phaseCount, allowedFailures)
		}
	}
	elapsed := time.Since(start)
	logInterval()
	sampleSockets()
	var finalRetrans uint64
	if soakUsers > 0 {
		finalRetrans = stressSoakTCPRetransmissions(t)
		g, fd, _ := sample()
		if g > peakG || fd > peakFD {
			peakG, peakFD = max(g, peakG), max(fd, peakFD)
		}
		checkNoSustainedRise(t, "mixed soak goroutines", float64(readyG), float64(g), 1.10)
		checkNoSustainedRise(t, "mixed soak descriptors", float64(readyFD), float64(fd), 1.10)
	}
	var after unix.Rusage
	var finalMem runtime.MemStats
	if err := unix.Getrusage(unix.RUSAGE_SELF, &after); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&finalMem)
	lockP99 := readLockP99()
	var up, down, received int64
	for i := range traffic {
		u, d := traffic[i].up.verified.Load(), traffic[i].down.verified.Load()
		up, down = up+u, down+d
		received += traffic[i].up.received.Load() + traffic[i].down.received.Load()
	}
	up, down, received = up-initialUp, down-initialDown, received-initialReceived
	stopBulk()
	<-watchDone
	<-probeDone
	bulk.Wait()
	joinStressBulk(t, traffic[:], bulkPorts[:], bulkResults[:])
	if extended {
		for i, port := range ports {
			if i%(poolSize/len(traffic)) == 0 || cutPorts[port] || i == 2 {
				continue
			}
			if err := wssmuxRecoveryEcho(users[port], []byte("silent stream survived")); err != nil {
				t.Errorf("silent stream on carrier %d: %v", port, err)
			}
		}
	}
	quiet.verify(t)
	cpu := float64(after.Utime.Nano()-before.Utime.Nano()+after.Stime.Nano()-before.Stime.Nano()) / 1e9
	goodput := up + down
	samples, reconnects, reasons := readStressTrace(t, trace.Name(), traceStart, users, failures, recoveryIDs, count, cuts)
	if reconnects == 0 {
		t.Error("no replacement carrier after the deliberate cut")
	}
	if len(samples) == 0 {
		t.Error("no admission timing samples")
	}
	slices.Sort(samples)
	churn := churnLatencies.total.stats()
	dial, exchange := dialLatencies.take(), exchangeLatencies.take()
	if dial.count != churn.count || exchange.count != churn.count || int(churn.count) != count-len(failures) {
		t.Errorf("successful probe accounting: churn=%d dial=%d exchange=%d want=%d", churn.count, dial.count, exchange.count, count-len(failures))
	}
	t.Logf("STRESS_CHURN_TIMING dial_p50_us=%d dial_p95_us=%d dial_p99_us=%d after_dial_p50_us=%d after_dial_p95_us=%d after_dial_p99_us=%d", dial.p50, dial.p95, dial.p99, exchange.p50, exchange.p95, exchange.p99)
	if soakUsers > 0 {
		gib := float64(goodput) / (1 << 30)
		t.Logf("STRESS_SOAK_COST conn_s=%.2f allocs_per_gib=%.0f retrans=%d rss_peak_kib=%d",
			float64(churn.count)/elapsed.Seconds(), float64(finalMem.Mallocs-initialMem.Mallocs)/gib,
			finalRetrans-initialRetrans, after.Maxrss)
	}
	t.Logf("STRESS_CHURN_TOTAL verified=%d p50_us=%d p95_us=%d p99_us=%d", churn.count, churn.p50, churn.p95, churn.p99)
	if extended {
		liveLatencies.take()
		persistent := liveLatencies.total.stats()
		t.Logf("STRESS_PERSISTENT_TOTAL verified=%d p50_us=%d p95_us=%d p99_us=%d", persistent.count, persistent.p50, persistent.p95, persistent.p99)
	}
	t.Logf("WSSMUX_STRESS carriers=%d maxprocs=%d loss=%s duration_s=%.3f probes=%d failures=%d timeouts=%d reconnects=%d cpu_s=%.3f cpu_s_per_gib=%.3f admission_p50_us=%d admission_p95_us=%d admission_p99_us=%d lock_p99_ns=%d peak_goroutines=%d peak_fd=%d peak_heap_bytes=%d peak_rss_kib=%d gc_cycles=%d gc_pause_ns=%d throughput_mbps=%.3f goodput_mbps=%.3f upstream_goodput_mbps=%.3f downstream_goodput_mbps=%.3f",
		poolSize, runtime.GOMAXPROCS(0), loss, elapsed.Seconds(), count, len(failures), reasons, reconnects, cpu, cpu/(float64(goodput)/(1<<30)),
		stressPercentile(samples, 50), stressPercentile(samples, 95), stressPercentile(samples, 99), lockP99, peakG, peakFD, peakHeap, after.Maxrss,
		finalMem.NumGC-initialMem.NumGC, finalMem.PauseTotalNs-initialMem.PauseTotalNs,
		stressMbps(received, elapsed), stressMbps(goodput, elapsed), stressMbps(up, elapsed), stressMbps(down, elapsed))
	t.Log(asymmetricCommand(t, "tc", "-s", "qdisc", "show", "dev", "bpnormal"))
	if len(victims) > 0 {
		t.Log(asymmetricCommand(t, "tc", "-s", "qdisc", "show", "dev", "bpvictim0"))
	}
}

type stressDirection struct {
	received atomic.Int64
	verified atomic.Int64
	last     atomic.Int64
	maxGap   atomic.Int64
}

type stressTraffic struct {
	up, down      stressDirection
	backendResult chan error
	cursor        atomic.Uint64
}

func startStressChurn(parent context.Context, n int, end time.Time, probe func(context.Context, int) time.Duration) (<-chan struct{}, func()) {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	for i := range n {
		workers.Go(func() {
			for ctx.Err() == nil && time.Now().Before(end) {
				pace := probe(ctx, i)
				select {
				case <-ctx.Done():
					return
				case <-time.After(pace):
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	return done, func() { cancel(); <-done }
}

func joinStressBulk(t *testing.T, traffic []stressTraffic, ports []int, results []error) {
	t.Helper()
	done, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	for i, err := range results {
		if err != nil {
			t.Errorf("bulk worker %d carrier %d public endpoint: %v", i, ports[i], err)
		}
		select {
		case err := <-traffic[i].backendResult:
			if err != nil {
				t.Errorf("bulk worker %d carrier %d backend endpoint: %v", i, ports[i], err)
			}
		case <-done.Done():
			t.Errorf("bulk worker %d carrier %d did not finish its backend terminal exchange", i, ports[i])
		}
	}
}

var stressClock = time.Now()

const stressProgressLimit = 5 * time.Second

func (d *stressDirection) gap(now time.Duration) time.Duration {
	return max(time.Duration(d.maxGap.Load()), now-time.Duration(d.last.Load()))
}

func watchStressBulk(t *testing.T, traffic []stressTraffic, ports []int, tunnel, entry int, backend string, soak bool, stop <-chan struct{}) {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	var captured bool
	var failed [8][2]bool
	var peaks [8][2]time.Duration
	check := func() {
		now := time.Since(stressClock)
		for i := range traffic {
			for j, direction := range []*stressDirection{&traffic[i].up, &traffic[i].down} {
				gap := direction.gap(now)
				peaks[i][j] = max(peaks[i][j], gap)
				if gap >= 2*time.Second && !captured {
					captured = true
					t.Logf("STRESS_STALL worker=%d carrier=%d direction=%d gap=%s", i, ports[i], j, gap)
					var filter string
					if soak {
						// At full scale, enumerating all backend sockets and
						// printing every goroutine can itself stall the test.
						filter = fmt.Sprintf("( sport = :%d and dport = :%d ) or ( sport = :%d and dport = :%d )",
							tunnel, ports[i], ports[i], tunnel)
					} else {
						_, backendPort, _ := net.SplitHostPort(backend)
						filter = fmt.Sprintf("( sport = :%d or dport = :%d or sport = :%s or dport = :%s or sport = :%d or dport = :%d )",
							ports[i], ports[i], backendPort, backendPort, entry, entry)
					}
					ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
					output, err := exec.CommandContext(ctx, "ss", "-tinm", filter).CombinedOutput()
					cancel()
					fmt.Fprintf(os.Stderr, "STRESS_SOCKET tunnel=%d carrier=%d error=%v\n%s\n", tunnel, ports[i], err, output)
					if !soak {
						_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2)
					}
				}
				if gap >= stressProgressLimit && !failed[i][j] {
					failed[i][j] = true
					t.Errorf("bulk worker %d carrier %d direction %d stalled for %s", i, ports[i], j, gap)
				}
			}
		}
	}
	for {
		select {
		case <-tick.C:
			check()
		case <-stop:
			check()
			for i := range traffic {
				t.Logf("STRESS_BULK worker=%d carrier=%d up_bytes=%d down_bytes=%d up_max_gap_ms=%d down_max_gap_ms=%d",
					i, ports[i], traffic[i].up.verified.Load(), traffic[i].down.verified.Load(),
					peaks[i][0].Milliseconds(), peaks[i][1].Milliseconds())
			}
			return
		}
	}
}

func startStressBackend(t *testing.T, stop <-chan struct{}, traffic *[8]stressTraffic) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var clients sync.WaitGroup
	var live sync.Map
	accepted := make(chan struct{})
	t.Cleanup(func() {
		ln.Close()
		<-accepted
		live.Range(func(c, _ any) bool { c.(net.Conn).Close(); return true })
		clients.Wait()
	})
	go func() {
		defer close(accepted)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			live.Store(conn, struct{}{})
			clients.Go(func() {
				defer live.Delete(conn)
				defer conn.Close()
				// Closing on error wakes the public end and reports the failure there.
				_ = serveStressConnection(conn, stop, traffic)
			})
		}
	}()
	return ln.Addr().String()
}

const stressBulkReady = 0xff

func startStressClient(conn net.Conn, worker byte) error {
	if err := conn.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte{0, worker}); err != nil {
		return err
	}
	var reply [1]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		return err
	}
	if reply[0] != stressBulkReady {
		return fmt.Errorf("bulk mode was not acknowledged: received %x", reply[0])
	}
	return nil
}

func serveStressConnection(conn net.Conn, stop <-chan struct{}, traffic *[8]stressTraffic) error {
	var command [1]byte
	if _, err := io.ReadFull(conn, command[:]); err != nil {
		return err
	}
	if command[0] == wanWarmupPayload[0] || command[0] == stressSoakEcho[0] {
		expected := wanWarmupPayload
		if command[0] == stressSoakEcho[0] {
			expected = string(stressSoakEcho)
		}
		// Carrier identification uses one echo on the connection retained
		// for the eventual duplex test.
		warmup := make([]byte, len(expected))
		warmup[0] = command[0]
		if _, err := io.ReadFull(conn, warmup[1:]); err != nil {
			return err
		}
		if string(warmup) != expected {
			return fmt.Errorf("invalid warmup payload")
		}
		if _, err := conn.Write(warmup); err != nil {
			return err
		}
		if _, err := io.ReadFull(conn, command[:]); err != nil {
			return err
		}
	}
	if command[0] == 0xfd {
		var size [1]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return err
		}
		request := make([]byte, 2+int(size[0]))
		request[0], request[1] = 0xfd, size[0]
		if _, err := io.ReadFull(conn, request[2:]); err != nil {
			return err
		}
		if _, err := conn.Write(request); err != nil {
			return err
		}
		if _, err := io.ReadFull(conn, command[:]); err != nil {
			return err
		}
	}
	if command[0] == 0xfe {
		var frame [stressSegmentSize]byte
		frame[0] = command[0]
		if _, err := io.ReadFull(conn, frame[1:]); err != nil {
			return err
		}
		if err := acceptStressSegment(frame[:], traffic); err != nil {
			return err
		}
		if _, err := conn.Write(frame[:]); err != nil {
			return err
		}
		_, err := io.CopyBuffer(struct{ io.Writer }{conn}, struct{ io.Reader }{conn}, make([]byte, 1024))
		return err
	}
	if command[0] != 0 {
		if _, err := conn.Write(command[:]); err != nil {
			return err
		}
		if command[0] == stressSoakEcho[0] {
			_, err := io.CopyBuffer(struct{ io.Writer }{conn}, struct{ io.Reader }{conn}, make([]byte, 1024))
			return err
		}
		_, err := io.Copy(conn, conn)
		return err
	}
	if _, err := io.ReadFull(conn, command[:]); err != nil {
		return err
	}
	if int(command[0]) >= len(traffic) {
		return fmt.Errorf("invalid bulk worker %d", command[0])
	}
	if _, err := conn.Write([]byte{stressBulkReady}); err != nil {
		return err
	}
	worker := &traffic[command[0]]
	err := runStressDuplex(conn, stop, 2, &worker.up, stressBulkInterval)
	if worker.backendResult != nil {
		worker.backendResult <- err
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "WSSMUX_STRESS_BACKEND worker=%d error=%q\n", command[0], err)
	}
	return err
}

func TestWSSMuxStressBackendUpgradesWarmConnection(t *testing.T) {
	client, backend := net.Pipe()
	defer client.Close()
	defer backend.Close()
	var traffic [8]stressTraffic
	stop := make(chan struct{})
	var stopping sync.Once
	stopBulk := func() { stopping.Do(func() { close(stop) }) }
	defer stopBulk()
	serverDone := make(chan error, 1)
	go func() { serverDone <- serveStressConnection(backend, stop, &traffic) }()
	if err := wssmuxRecoveryEcho(client, []byte(wanWarmupPayload)); err != nil {
		t.Fatal(err)
	}
	if err := startStressClient(client, 0); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- runStressDuplex(client, stop, 1, &traffic[0].down, stressBulkInterval) }()
	waitWSSMuxRecoveryCondition(t, time.Second, "duplex block verification", func() bool {
		return traffic[0].up.verified.Load() != 0 && traffic[0].down.verified.Load() != 0
	})
	stopBulk()
	if err := errors.Join(<-result, <-serverDone); err != nil {
		t.Fatal(err)
	}
}

const stressBlockSize = 16 << 10
const stressBulkInterval = stressBlockSize * 8 * time.Second / 30_000_000

func runStressDuplex(conn net.Conn, stop <-chan struct{}, marker byte, received *stressDirection, interval time.Duration) error {
	const block = stressBlockSize
	result := make(chan error, 1)
	write := func() error {
		payload := bytes.Repeat([]byte{marker}, block)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for i := uint64(0); ; i++ {
			if err := conn.SetWriteDeadline(time.Now().Add(8 * time.Second)); err != nil {
				return err
			}
			select {
			case <-stop:
				var terminal [9]byte
				binary.LittleEndian.PutUint64(terminal[1:], i)
				_, err := conn.Write(terminal[:])
				return err
			case <-ticker.C:
				binary.LittleEndian.PutUint64(payload[1:], i)
				n, err := conn.Write(payload)
				if err != nil {
					return fmt.Errorf("write bulk block %d: %w", i, err)
				}
				if n != len(payload) {
					return io.ErrShortWrite
				}
			}
		}
	}
	go func() {
		err := write()
		if err != nil {
			_ = conn.Close()
		}
		result <- err
	}()
	data := make([]byte, block)
	want := bytes.Repeat([]byte{3 - marker}, block)
	var readErr error
	for i := uint64(0); ; i++ {
		if readErr = conn.SetReadDeadline(time.Now().Add(8 * time.Second)); readErr != nil {
			break
		}
		if _, readErr = io.ReadFull(conn, data[:1]); readErr != nil {
			readErr = fmt.Errorf("read bulk header %d: %w", i, readErr)
			break
		}
		if data[0] == 0 {
			select {
			case <-stop:
				if _, readErr = io.ReadFull(conn, data[1:9]); readErr == nil && binary.LittleEndian.Uint64(data[1:9]) != i {
					readErr = fmt.Errorf("bulk terminal sequence does not match %d received blocks", i)
				}
			default:
				readErr = fmt.Errorf("bulk stream ended during the workload at block %d", i)
			}
			break
		}
		n, err := io.ReadFull(conn, data[1:])
		received.received.Add(int64(1 + n))
		if err != nil {
			readErr = fmt.Errorf("read bulk payload %d: %w", i, err)
			break
		}
		binary.LittleEndian.PutUint64(want[1:], i)
		if !bytes.Equal(data, want) {
			readErr = fmt.Errorf("payload mismatch at block %d", i)
			break
		}
		received.verified.Add(block)
		now := int64(time.Since(stressClock))
		if previous := received.last.Swap(now); previous != 0 {
			received.maxGap.Store(max(received.maxGap.Load(), now-previous))
		}
	}
	if readErr != nil {
		_ = conn.Close()
	}
	return errors.Join(readErr, <-result)
}

func stressMbps(bytes int64, duration time.Duration) float64 {
	return float64(bytes) * 8 / duration.Seconds() / 1e6
}

func stressPercentile(sorted []int64, percent int) int64 {
	if len(sorted) == 0 {
		return -1
	}
	return sorted[(len(sorted)*percent+99)/100-1]
}

func readStressTrace(t *testing.T, path string, offset int64, initial map[int]net.Conn, failures []wanProbe, recoveryIDs map[uint64]bool, attempts int, cuts map[int][2]time.Time) ([]int64, int, int) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	admissions := make(map[uint64]*stressAdmission, attempts)
	events := make(map[int][]wanStage)
	for _, failure := range failures {
		events[failure.port] = nil
	}
	seen := make(map[int]bool)
	var samples []int64
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "WSSMUX_STRESS_BACKEND ") {
			t.Log(line)
			continue
		}
		if peer, ok := strings.CutPrefix(line, "WSSMUX_CARRIER peer="); ok {
			_, raw, err := net.SplitHostPort(peer)
			port, _ := strconv.Atoi(raw)
			if err == nil && port > 0 && initial[port] == nil {
				seen[port] = true
			}
			continue
		}
		if !strings.HasPrefix(line, "WSSMUX_STAGE ") {
			continue
		}
		e := parseWANStage(t, line)
		if recoveryIDs[e.id] {
			continue
		}
		a := admissions[e.id]
		if a == nil {
			a = &stressAdmission{}
			admissions[e.id] = a
		}
		if err := a.add(e); err != nil {
			t.Errorf("trace id=%d: %v", e.id, err)
		}
		if _, wanted := events[e.source]; wanted {
			events[e.source] = append(events[e.source], e)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	byPath := map[int]int{}
	retries, queued, pressure := 0, 0, 0
	for id, a := range admissions {
		if !a.accepted {
			t.Errorf("missing accepted event for id=%d", id)
		}
		retries += max(0, a.selections-1)
		if a.announced {
			samples = append(samples, a.delay)
			byPath[a.carrier]++
			if a.pressure > 0 {
				pressure++
			}
		} else {
			queued++
		}
	}
	connected := attempts
	for _, p := range failures {
		if p.port == 0 {
			connected--
		}
	}
	if len(admissions) != connected || len(samples) < attempts-len(failures) {
		t.Errorf("admission mismatch: accepted=%d connected=%d announced=%d successes=%d", len(admissions), connected, len(samples), attempts-len(failures))
	}
	t.Logf("STRESS_ACCOUNTING attempts=%d dial_failures=%d accepted=%d announced=%d unannounced=%d retries=%d recovery=%d pressured=%d carriers=%d per_carrier=%v", attempts, attempts-connected, len(admissions), len(samples), queued, retries, len(recoveryIDs), pressure, len(byPath), byPath)
	timeoutCount := 0
	byCarrier := make(map[int]int)
	byReason := make(map[string]int)
	for _, p := range failures {
		stage := matchWANStage(p, events[p.port])
		window, ok := cuts[stage.carrier]
		if !ok || !stressDisconnect(p.err) || p.ended.Before(window[0]) || p.at.After(window[1]) {
			t.Errorf("churn failure outside confirmed carrier cut: id=%d carrier=%d err=%v", stage.id, stage.carrier, p.err)
		}
		t.Logf("STRESS_FAILURE source=%d id=%d phase=%s stage=%s carrier=%d pressure=%d ready=%d busy=%d start_us=%d stage_us=%d end_us=%d dial_us=%d first_read_us=%d read_bytes=%d expected_bytes=%d err=%v", p.port, stage.id, p.phase, stage.name, stage.carrier, stage.pressure, stage.ready, stage.busy, p.at.UnixMicro(), stage.at, p.ended.UnixMicro(), p.dial.Microseconds(), p.first.Microseconds(), p.readBytes, p.expectedBytes, p.err)
		var timeout net.Error
		if errors.As(p.err, &timeout) && timeout.Timeout() {
			timeoutCount++
			byCarrier[stage.carrier]++
			byReason[wanTimeoutReason(p, stage, false)]++
		} else if !errors.Is(p.err, io.EOF) {
			t.Logf("stress probe error source=%d carrier=%d: %v", p.port, stage.carrier, p.err)
		}
	}
	t.Logf("STRESS_TIMEOUTS reasons=%v carriers=%v", byReason, byCarrier)
	return samples, len(seen), timeoutCount
}

func TestWSSMuxStressCancelJoinsBlockedAndSleepingWorkers(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	entered := make(chan struct{}, 2)
	var calls atomic.Int32
	done, stop := startStressChurn(t.Context(), 2, time.Now().Add(time.Hour), func(ctx context.Context, i int) time.Duration {
		calls.Add(1)
		entered <- struct{}{}
		if i == 0 {
			runWANProbeContext(ctx, ln.Addr().String(), []byte("x"))
		}
		return time.Hour
	})
	defer stop()
	<-entered
	<-entered
	c, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if _, err := io.ReadFull(c, b[:]); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	stop()
	select {
	case <-done:
	default:
		t.Fatal("workers still running")
	}
	if _, err := c.Read(b[:]); err != io.EOF || calls.Load() != 2 || time.Since(start) >= time.Second {
		t.Fatalf("cleanup: %v, calls=%d", err, calls.Load())
	}
}

func TestWSSMuxStressReportsTerminalStall(t *testing.T) {
	var d stressDirection
	d.last.Store(int64(time.Second))
	d.maxGap.Store(int64(700 * time.Millisecond))
	if got := d.gap(9 * time.Second); got != 8*time.Second {
		t.Fatalf("gap=%v", got)
	}
}

func stressOffset(t *testing.T, f *os.File) int64 {
	t.Helper()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// Selection is speculative. One accepted ID may be requeued several times
// before the stream is actually announced and handed to the relay.
type stressAdmission struct {
	accepted, announced           bool
	selections, carrier, pressure int
	delay                         int64
}

func (a *stressAdmission) add(e wanStage) error {
	switch e.name {
	case "accepted":
		if a.accepted {
			return errors.New("duplicate accept")
		}
		a.accepted = true
	case "selected":
		if a.announced {
			return errors.New("selection after commit")
		}
		a.selections++
		a.delay = e.at - e.accepted
		a.carrier = e.carrier
		a.pressure = e.pressure
	case "announced":
		if a.announced || a.selections == 0 || a.carrier != e.carrier {
			return errors.New("duplicate or unmatched announcement")
		}
		a.announced = true
	}
	return nil
}

func TestWSSMuxStressAdmissionRetry(t *testing.T) {
	var a stressAdmission
	for _, e := range []wanStage{{name: "accepted"}, {name: "selected", carrier: 1, at: 1}, {name: "requeued"}, {name: "selected", carrier: 2, at: 7}, {name: "announced", carrier: 2}} {
		if err := a.add(e); err != nil {
			t.Fatal(err)
		}
	}
	if !a.announced || a.selections != 2 || a.carrier != 2 || a.delay != 7 {
		t.Fatalf("%+v", a)
	}
	for _, stage := range []string{"accepted", "announced", "selected"} {
		if a.add(wanStage{name: stage, carrier: 2}) == nil {
			t.Fatal("accepted duplicate " + stage)
		}
	}
}

// This cursor belongs to the test application. smux has no migration or
// replay facility. Never silently retry a partially acknowledged TCP write.
const stressSegmentSize = 4096

func stressSegment(slot int, offset uint64) []byte {
	frame := make([]byte, stressSegmentSize)
	for i := 0; i < len(frame); i += 16 {
		frame[i], frame[i+1] = 0xfe, byte(slot)
		binary.BigEndian.PutUint64(frame[i+2:], offset+uint64(i))
		for j := 10; j < 16; j++ {
			frame[i+j] = byte(slot + i + j)
		}
	}
	return frame
}
func acceptStressSegment(frame []byte, traffic *[8]stressTraffic) error {
	if len(frame) != stressSegmentSize || int(frame[1]) >= len(traffic) {
		return errors.New("bad stress segment")
	}
	slot := int(frame[1])
	offset := binary.BigEndian.Uint64(frame[2:])
	if !bytes.Equal(frame, stressSegment(slot, offset)) || !traffic[slot].cursor.CompareAndSwap(offset, offset+stressSegmentSize) {
		return fmt.Errorf("corrupt or discontinuous segment flow=%d offset=%d", slot, offset)
	}
	return nil
}
func TestWSSMuxStressSequenceAcrossReconnect(t *testing.T) {
	var traffic [8]stressTraffic
	echo := func(offset uint64) {
		c, b := net.Pipe()
		done := make(chan error, 1)
		go func() { defer b.Close(); done <- serveStressConnection(b, nil, &traffic) }()
		err := wssmuxEchoWithin(c, stressSegment(3, offset), time.Second)
		c.Close()
		if serverErr := <-done; serverErr != nil || err != nil {
			t.Fatal(err, serverErr)
		}
	}
	echo(0)
	corrupt := stressSegment(3, stressSegmentSize)
	corrupt[500] ^= 1
	for _, bad := range [][]byte{corrupt, stressSegment(3, 0), stressSegment(3, 2*stressSegmentSize), corrupt[:100]} {
		if acceptStressSegment(bad, &traffic) == nil {
			t.Fatal("accepted duplicate, gap or corruption")
		}
	}
	echo(stressSegmentSize)
}

func TestWSSMuxStressBackendCleanup(t *testing.T) {
	var peer net.Conn
	t.Run("blocked backend", func(t *testing.T) {
		var traffic [8]stressTraffic
		addr := startStressBackend(t, make(chan struct{}), &traffic)
		var err error
		peer, err = net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := wssmuxEchoWithin(peer, []byte(wanWarmupPayload), time.Second); err != nil {
			t.Fatal(err)
		}
		// Return with the peer open and backend waiting for a command.
	})
	if peer == nil {
		return
	}
	defer peer.Close()
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); !stressDisconnect(err) {
		t.Fatalf("handler survived cleanup: %v", err)
	}
}

// Only for the loopback load generator. With one port parity crowded by
// silent clients, a default Linux connect can spend most of its time in
// the ephemeral-port search. Exercise the same per-socket option as the
// WSSMux backend while keeping the namespace's port limits and exclusions.
// Fail explicitly if a requested experiment is unsupported.
func stressDialRange(_, _ string, raw syscall.RawConn) error {
	var optErr error
	if err := raw.Control(func(fd uintptr) {
		ports := uint32(65535)<<16 | 1
		optErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_LOCAL_PORT_RANGE, int(ports))
	}); err != nil {
		return err
	}
	return optErr
}

func TestWSSMuxStressGeneratorDialRange(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	for _, enabled := range []bool{false, true, false} {
		d := net.Dialer{Timeout: time.Second}
		if enabled {
			d.Control = stressDialRange
		}
		c, err := d.DialContext(t.Context(), "tcp4", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		server, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		server.Close()
		raw, err := c.(*net.TCPConn).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		var got int
		var optErr error
		if err := raw.Control(func(fd uintptr) { got, optErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_LOCAL_PORT_RANGE) }); err != nil {
			t.Fatal(err)
		}
		if !enabled && errors.Is(optErr, unix.ENOPROTOOPT) {
			// A requested experiment must surface the unsupported option.
			d.Control = stressDialRange
			conn, err := d.DialContext(t.Context(), "tcp4", listener.Addr().String())
			if conn != nil {
				conn.Close()
			}
			if !errors.Is(err, unix.ENOPROTOOPT) {
				t.Fatalf("unsupported range: %v", err)
			}
			return
		}
		var want uint32
		if enabled {
			want = 0xffff0001
		}
		if optErr != nil || uint32(got) != want {
			t.Fatalf("range enabled=%t got=%x err=%v", enabled, uint32(got), optErr)
		}
	}
}

// A multi-hour soak can collect hundreds of snapshots. Keep both ends of
// the carriers, but allow the caller to omit thousands of idle user sockets.
func stressSocketFilter(tunnel, entry int, carriersOnly bool) string {
	if carriersOnly {
		return fmt.Sprintf("( sport = :%d or dport = :%d )", tunnel, tunnel)
	}
	return fmt.Sprintf("( sport = :%d or dport = :%d or sport = :%d )", tunnel, tunnel, entry)
}

func TestWSSMuxStressSocketFilter(t *testing.T) {
	if got := stressSocketFilter(9000, 8000, true); got != "( sport = :9000 or dport = :9000 )" {
		t.Fatal(got)
	}
	if got := stressSocketFilter(9000, 8000, false); got != "( sport = :9000 or dport = :9000 or sport = :8000 )" {
		t.Fatal(got)
	}
}
