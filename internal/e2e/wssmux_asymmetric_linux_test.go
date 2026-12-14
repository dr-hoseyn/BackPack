//go:build linux

package e2e

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

func readWANStages(t *testing.T, path string) map[int][]wanStage {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	bySource := make(map[int][]wanStage)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if !strings.HasPrefix(scanner.Text(), "WSSMUX_STAGE ") {
			continue
		}
		e := parseWANStage(t, scanner.Text())
		bySource[e.source] = append(bySource[e.source], e)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return bySource
}

func matchWANReply(p wanProbe, stage wanStage, replies []asymmetricAdmission) int {
	for i, a := range replies {
		if a.id != 0 {
			if a.id == stage.id || (stage.id == 0 &&
				a.accepted >= p.at.UnixMicro()-999 && a.accepted <= p.ended.UnixMicro()) {
				return i
			}
			continue
		}
		if p.err == nil || time.Duration(a.queue+a.open+a.announce+a.reply)*time.Microsecond >= p.ended.Sub(p.at)-30*time.Millisecond {
			return i
		}
	}
	return -1
}

// A healthy exchange takes 40 ms on this path plus the usual 20 ms
// inter-probe pause. Issue one per worker on that cadence even if an earlier
// reply is stuck. Each probe retains its own dial and I/O deadlines. Join
// every attempt before stopping bulk traffic or sampling resource usage.
func runQueueProbes(start time.Time, duration time.Duration, probe func(int) wanProbe) []wanProbe {
	const interval = 60 * time.Millisecond
	results := make([]wanProbe, duration/interval)
	var pending sync.WaitGroup
	for i := range results {
		time.Sleep(time.Until(start.Add(time.Duration(i) * interval)))
		pending.Go(func() { results[i] = probe(i) })
	}
	pending.Wait()
	return results
}

func TestWSSMuxQueueProbeCadence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		results := runQueueProbes(start, time.Minute, func(i int) wanProbe {
			p := wanProbe{at: time.Now(), port: i}
			if i == 0 || i == 999 {
				time.Sleep(time.Second)
				p.err = io.ErrUnexpectedEOF
			}
			return p
		})
		if len(results) != 1000 {
			t.Fatalf("got %d attempts per worker", len(results))
		}
		for i, p := range results {
			if p.port != i || p.at.Sub(start) != time.Duration(i)*60*time.Millisecond ||
				(p.err != nil) != (i == 0 || i == 999) {
				t.Fatalf("attempt %d: index=%d start=%v err=%v", i, p.port, p.at.Sub(start), p.err)
			}
		}
	})
}

// Run only in a disposable network namespace. The carrier is identified by the
// server's admission trace, and the higher-priority filter matches its TCP port.
func TestWSMuxAsymmetricCarriers(t *testing.T) {
	const (
		minimumProbes         = 400
		expectedProbeFailures = 0
		expectedBulkFailures  = 0
	)
	scenario := os.Getenv("BP_ASYMMETRIC_SCENARIO")
	if scenario == "" {
		t.Skip("requires a disposable network namespace and netem")
	}
	if os.Getenv("BP_ASYMMETRIC_NETNS") != "1" {
		t.Fatal("run the test in the dedicated workflow network namespace")
	}
	settled := scenario == "wan-asymmetric-steady"
	wan := scenario == "wan-equal" || scenario == "wan-asymmetric" || settled
	bulkEchoTimeout := wssmuxEchoTimeout
	if scenario == "loss-high" {
		// A 64 KiB echo on the 5%-loss carrier can need several TCP
		// retransmissions. Allow recovery while keeping every echo verified.
		bulkEchoTimeout = 5 * time.Second
	}
	stop := make(chan struct{})
	payload := bytes.Repeat([]byte("bulk0123"), 8192)
	var backendAddr string
	if wan {
		// Smaller writes spread the paced load over more timer ticks.
		payload = payload[:16<<10]
		backendAddr = startAsymmetricBulkBackend(t, stop, payload)
	} else {
		backendAddr = startEchoBackend(t).addr
	}
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "asymmetric-wssmux-test-token"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backendAddr, token)
	client := baseClientConfig("wssmux", fmt.Sprintf("127.0.0.1:%d", tunnelPort), token, nil)
	server.MuxVersion, client.MuxVersion = 2, 2
	poolSize := 8
	var probeDuration time.Duration
	probeWorkersCount := 4
	switch scenario {
	case "wan-equal", "wan-asymmetric", "wan-asymmetric-steady":
		configureBoundedWSMux(server, client)
		probeDuration, probeWorkersCount = 30*time.Second, 8
	case "loss", "loss-high":
		// A 400-probe run puts only four observations in the p99 tail.
		// Use a common measurement window to sample more loss events.
		probeDuration = 35 * time.Second
	case "queue":
		// Run both revisions at the healthy link's offered rate. A
		// closed loop here made the slower arm process 670 short TCP
		// connections instead of 3792 while charging CPU only to bulk GiB.
		probeDuration = time.Minute
	case "steady32":
		poolSize, probeDuration = 32, time.Minute
	case "steady64":
		poolSize, probeDuration = 64, time.Minute
	case "steady128":
		// With 128 carriers a minute yielded only 18 impaired-carrier probes
		// on the baseline. Sample both arms longer at the same offered load.
		poolSize, probeDuration = 128, 2*time.Minute
	case "soak64":
		poolSize, probeDuration = 64, 3*time.Minute
	}
	client.ConnectionPool, client.WSMuxMaxSessions = poolSize, poolSize
	trace := prepareWANTrace(t, entryPort, os.Getenv("BP_ASYMMETRIC_TRACE"))
	configureAsymmetricLink(t)
	seed := os.Getenv("BP_ASYMMETRIC_SEED")
	seedNumber, err := strconv.Atoi(seed)
	if err != nil || seedNumber < 0 {
		t.Fatalf("invalid seed %q", seed)
	}
	if wan {
		configureAsymmetricPath(t, tunnelPort, nil, scenario, seed)
	}
	tun := runPair(t, server, client, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}

	bulk := warmWANPool(t, tun, trace, poolSize)
	ports := make([]int, 0, len(bulk))
	for port := range bulk {
		ports = append(ports, port)
	}
	slices.Sort(ports)
	victimCount := 1
	if scenario == "multiple" {
		victimCount = 3
	}
	victims := make([]int, victimCount)
	for i := range victims {
		victims[i] = ports[(seedNumber+i)%len(ports)]
	}
	configureAsymmetricPath(t, tunnelPort, victims, scenario, seed)

	traceStart := len(readAsymmetricAdmissions(t, trace.Name()))
	var bulkBytes atomic.Int64
	type bulkResult struct {
		port, exchanges int
		err             error
	}
	bulkResults := make(chan bulkResult, len(bulk))
	bulkPorts := make([]int, 0, 8)
	var bulkWorkers sync.WaitGroup
	var before, after unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	stride := poolSize / 8
	victimGroup := seedNumber % poolSize / stride
	for i, port := range ports {
		// Always exercise impaired carriers, then spread the other workers
		// across the sorted pool. Every non-worker stream stays open.
		if !slices.Contains(victims, port) && (i%stride != 0 || i/stride == victimGroup) {
			continue
		}
		conn := bulk[port]
		bulkPorts = append(bulkPorts, port)
		bulkWorkers.Go(func() {
			result := bulkResult{port: port}
			defer func() { bulkResults <- result }()
			if wan {
				result.exchanges, result.err = readAsymmetricBulk(conn, payload, &bulkBytes)
				return
			}
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := wssmuxEchoWithin(conn, payload, bulkEchoTimeout); err != nil {
					result.err = err
					return
				}
				result.exchanges++
				bulkBytes.Add(int64(len(payload)))
				time.Sleep(25 * time.Millisecond)
			}
		})
	}
	time.Sleep(time.Second)
	pathDiagnostics := make(chan struct{})
	if wan && scenario != "wan-equal" {
		asymmetricCommand(t, "tc", "qdisc", "change", "dev", "bpvictim0", "root",
			"netem", "delay", "25ms", "loss", "0%", "rate", "500mbit", "limit", "8192", "seed", seed)
		go func() {
			defer close(pathDiagnostics)
			for range 3 {
				time.Sleep(500 * time.Millisecond)
				filter := fmt.Sprintf("( sport = :%d or dport = :%d )", victims[0], victims[0])
				output, err := exec.Command("ss", "-tinm", filter).CombinedOutput()
				fmt.Fprintf(trace, "WAN_SOCKET_CAPTURE at_us=%d carrier=%d error=%v\n%s\n",
					time.Now().UnixMicro(), victims[0], err, output)
			}
		}()
	} else {
		close(pathDiagnostics)
	}
	var bulkAtStart int64
	legacyTraceStart := traceStart
	if settled {
		// Give the scheduler normal admission traffic while TCP RTT and bulk
		// delivery settle. The original WAN scenario still tests the transition.
		warmUntil := time.Now().Add(8 * time.Second)
		var warm sync.WaitGroup
		var failed, total atomic.Int64
		for worker := range probeWorkersCount {
			warm.Go(func() {
				for i := 0; time.Now().Before(warmUntil); i++ {
					request := fmt.Appendf(nil, "settle-%d-%d", worker, i)
					if p := runWANProbe(tun.Entry, request); p.err != nil {
						failed.Add(1)
					}
					total.Add(1)
					time.Sleep(20 * time.Millisecond)
				}
			})
		}
		warm.Wait()
		t.Logf("WAN_SETTLING probes=%d failures=%d", total.Load(), failed.Load())
		if failed.Load() != 0 {
			t.Errorf("settling traffic failed on %d probes", failed.Load())
		}
		// Older main traces have no acceptance time. Take a record
		// watermark after the settling probes have finished for that arm.
		legacyTraceStart = len(readAsymmetricAdmissions(t, trace.Name()))
		started, bulkAtStart = time.Now(), bulkBytes.Load()
		if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
			t.Fatal(err)
		}
	}

	results := make([][]wanProbe, probeWorkersCount)
	probeEnd := time.Now().Add(probeDuration)
	var probeWorkers sync.WaitGroup
	for worker := range results {
		probeWorkers.Go(func() {
			if scenario == "queue" {
				results[worker] = runQueueProbes(probeEnd.Add(-probeDuration), probeDuration, func(i int) wanProbe {
					return runWANProbe(tun.Entry, fmt.Appendf(nil, "short-connection-%d-%d", worker, i))
				})
				return
			}
			for i := 0; ; i++ {
				if probeDuration == 0 && i == minimumProbes/probeWorkersCount ||
					probeDuration != 0 && !time.Now().Before(probeEnd) {
					break
				}
				request := fmt.Appendf(nil, "short-connection-%d-%d", worker, i)
				results[worker] = append(results[worker], runWANProbe(tun.Entry, request))
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	probeWorkers.Wait()
	<-pathDiagnostics
	close(stop)
	bulkWorkers.Wait()
	elapsed := time.Since(started)
	if err := unix.Getrusage(unix.RUSAGE_SELF, &after); err != nil {
		t.Fatal(err)
	}
	close(bulkResults)
	var failedBulk int
	var healthyBulk []int
	for result := range bulkResults {
		if result.err != nil || result.exchanges == 0 {
			failedBulk++
			t.Errorf("bulk carrier %d completed %d exchanges: %v", result.port, result.exchanges, result.err)
		} else {
			healthyBulk = append(healthyBulk, result.port)
		}
	}
	reports := len(healthyBulk) + failedBulk
	failedBulk += len(bulkPorts) - reports
	// Verify each worker's original stream still echoes at the end of the
	// workload. Keep these final checks outside the resource measurement.
	terminal := make(chan bulkResult, len(healthyBulk))
	for _, port := range healthyBulk {
		go func() {
			request := fmt.Appendf(nil, "bulk-final-%d", port)
			terminal <- bulkResult{port: port, err: wssmuxEchoWithin(bulk[port], request, bulkEchoTimeout)}
		}()
	}
	for range healthyBulk {
		result := <-terminal
		if result.err != nil {
			failedBulk++
			t.Errorf("bulk carrier %d failed final echo: %v", result.port, result.err)
		}
	}
	records := readAsymmetricAdmissions(t, trace.Name())
	bySource := make(map[int][]asymmetricAdmission)
	for offset, a := range records[traceStart:] {
		if settled && ((a.accepted == 0 && traceStart+offset < legacyTraceStart) ||
			(a.accepted != 0 && a.accepted < started.UnixMicro()-999)) {
			continue
		}
		bySource[a.source] = append(bySource[a.source], a)
	}
	var latencies, queues, opens, replies, victimLatencies, tcpRTTs []int64
	perCarrier := make(map[int]int)
	var failed, timeouts, missing, extraTraces int
	timeoutsByCarrier := make(map[int]int)
	timeoutReasons := make(map[string]int)
	stages := readWANStages(t, trace.Name())
	probes := slices.Concat(results[:]...)
	slices.SortFunc(probes, func(a, b wanProbe) int { return a.at.Compare(b.at) })
	count := len(probes)
	if scenario == "queue" && count != 4000 {
		t.Errorf("queue workload: got %d probes, want 4000", count)
	}
	for _, p := range probes {
		stage := matchWANStage(p, stages[p.port])
		sourceReplies := bySource[p.port]
		var a asymmetricAdmission
		index := matchWANReply(p, stage, sourceReplies)
		if index >= 0 {
			a = sourceReplies[index]
			bySource[p.port] = slices.Delete(sourceReplies, index, index+1)
		}
		carrier := stage.carrier
		if carrier == 0 {
			carrier = a.carrier
		}
		if carrier != 0 {
			perCarrier[carrier]++
		}
		if p.err != nil {
			failed++
			var timeout net.Error
			if errors.As(p.err, &timeout) && timeout.Timeout() {
				timeouts++
				reason := wanTimeoutReason(p, stage, index >= 0)
				timeoutReasons[reason]++
				timeoutsByCarrier[carrier]++
				t.Logf("WAN_TIMEOUT reason=%q source=%d carrier=%d impaired=%t stage=%s rank_rtt_us=%d pressure=%d ready=%d busy=%d draining=%d closed=%d queue_us=%d open_us=%d announce_us=%d reply_us=%d",
					reason, p.port, carrier, slices.Contains(victims, carrier), stage.name, stage.rtt, stage.pressure, stage.ready, stage.busy, stage.draining, stage.closed, a.queue, a.open, a.announce, a.reply)
			}
			t.Errorf("probe failed: %v", p.err)
			continue
		}
		latencies = append(latencies, p.first.Microseconds())
		if index < 0 {
			missing++
			continue
		}
		queues = append(queues, a.queue)
		opens = append(opens, a.open)
		replies = append(replies, a.reply)
		if a.tcpRTT > 0 {
			tcpRTTs = append(tcpRTTs, a.tcpRTT)
		}
		if slices.Contains(victims, a.carrier) {
			victimLatencies = append(victimLatencies, p.first.Microseconds())
		}
	}
	for _, traces := range bySource {
		extraTraces += len(traces)
	}
	if extraTraces != 0 {
		t.Errorf("%d unmatched admission traces after warmup", extraTraces)
	}
	percentile := func(values []int64, percent int) int64 {
		if len(values) == 0 {
			return -1
		}
		slices.Sort(values)
		return values[(len(values)*percent+99)/100-1]
	}
	userCPU := float64(after.Utime.Nano()-before.Utime.Nano()) / 1e9
	systemCPU := float64(after.Stime.Nano()-before.Stime.Nano()) / 1e9
	measuredBulk := bulkBytes.Load() - bulkAtStart
	bulkGiB := float64(measuredBulk) / (1 << 30)
	t.Logf("ASYMMETRIC scenario=%s seed=%s probes=%d failed=%d timeouts=%d bulk_errors=%d bulk_workers=%d missing_trace=%d extra_trace=%d victim_probes=%d active_carriers=%d p50_us=%d p95_us=%d p99_us=%d victim_p99_us=%d queue_p99_us=%d open_p99_us=%d reply_p99_us=%d goodput_mbps=%.3f tcp_rtt_p50_us=%d tcp_rtt_p95_us=%d tcp_rtt_samples=%d elapsed_s=%.3f cpu_s=%.4f cpu_pct_one_core=%.3f cpu_s_per_gib=%.3f peak_rss_kib=%d",
		scenario, seed, count, failed, timeouts, failedBulk, len(bulkPorts), missing, extraTraces, len(victimLatencies), len(perCarrier), percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99),
		percentile(victimLatencies, 99), percentile(queues, 99), percentile(opens, 99), percentile(replies, 99), float64(measuredBulk)*8/elapsed.Seconds()/1e6,
		percentile(tcpRTTs, 50), percentile(tcpRTTs, 95), len(tcpRTTs), elapsed.Seconds(), userCPU+systemCPU,
		(userCPU+systemCPU)*100/elapsed.Seconds(), (userCPU+systemCPU)/bulkGiB, after.Maxrss)
	t.Logf("CARRIER_COUNTS admissions=%v timeouts=%v reasons=%v impaired=%v", perCarrier, timeoutsByCarrier, timeoutReasons, victims)
	for i := range victims {
		t.Log(asymmetricCommand(t, "tc", "-s", "qdisc", "show", "dev", fmt.Sprintf("bpvictim%d", i)))
	}
	if count < minimumProbes || failed > expectedProbeFailures || failedBulk > expectedBulkFailures ||
		len(bulkPorts) != 8 || len(latencies) < count-expectedProbeFailures || missing != 0 || extraTraces != 0 ||
		measuredBulk == 0 || len(tcpRTTs) != len(latencies) {
		t.Fatalf("incomplete workload: probes=%d successes=%d failed=%d bulk_errors=%d missing_trace=%d TCP_INFO=%d bulk_bytes=%d",
			count, len(latencies), failed, failedBulk, missing, len(tcpRTTs), measuredBulk)
	}
	for carrier := range perCarrier {
		if _, ok := bulk[carrier]; !ok {
			t.Fatalf("unexpected replacement carrier %d", carrier)
		}
	}
}

// The echo endpoint recognizes a zero mode byte after warmup and then sends a
// paced download. The probe payloads and terminal echoes are printable text.
func startAsymmetricBulkBackend(t *testing.T, stop <-chan struct{}, payload []byte) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				serveAsymmetricBulk(conn, stop, payload)
			}()
		}
	}()
	return listener.Addr().String()
}

func serveAsymmetricBulk(conn net.Conn, stop <-chan struct{}, payload []byte) {
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		if n == 1 && buf[0] == 0 {
			if err := sendAsymmetricBulk(conn, stop, payload); err != nil {
				return
			}
			continue
		}
		if n != 0 {
			if _, writeErr := conn.Write(buf[:n]); writeErr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func sendAsymmetricBulk(conn net.Conn, stop <-chan struct{}, payload []byte) error {
	const bitsPerSecond = 30_000_000
	ticker := time.NewTicker(time.Duration(len(payload)*8) * time.Second / bitsPerSecond)
	defer ticker.Stop()
	for {
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		select {
		case <-stop:
			// A zero byte ends the download at a block boundary.
			if _, err := conn.Write([]byte{0}); err != nil {
				return err
			}
			return conn.SetWriteDeadline(time.Time{})
		case <-ticker.C:
			if n, err := conn.Write(payload); err != nil {
				return err
			} else if n != len(payload) {
				return io.ErrShortWrite
			}
		}
	}
}

func readAsymmetricBulk(conn net.Conn, payload []byte, total *atomic.Int64) (int, error) {
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return 0, err
	}
	if _, err := conn.Write([]byte{0}); err != nil {
		return 0, err
	}
	reply := make([]byte, len(payload))
	var exchanges int
	for {
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return exchanges, err
		}
		if _, err := io.ReadFull(conn, reply[:1]); err != nil {
			return exchanges, err
		}
		if reply[0] == 0 {
			return exchanges, conn.SetReadDeadline(time.Time{})
		}
		if _, err := io.ReadFull(conn, reply[1:]); err != nil {
			return exchanges, err
		}
		if !bytes.Equal(reply, payload) {
			return exchanges, fmt.Errorf("bulk payload mismatch")
		}
		exchanges++
		total.Add(int64(len(payload)))
	}
}
