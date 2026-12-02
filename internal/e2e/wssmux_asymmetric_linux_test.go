//go:build linux

package e2e

import (
	"bufio"
	"bytes"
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
	"time"

	"golang.org/x/sys/unix"
)

type asymmetricAdmission struct {
	source, carrier              int
	queue, open, announce, reply int64
	tcpRTT                       int64
}

func readAsymmetricAdmissions(t *testing.T, path string) []asymmetricAdmission {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var records []asymmetricAdmission
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var a asymmetricAdmission
		var stream, notSentStart, notSentEnd, retransStart, retransEnd, rttStart int
		var tcpAvailable bool
		n, _ := fmt.Sscanf(scanner.Text(), "WSSMUX_ADMISSION source_port=%d queue_us=%d open_us=%d announce_us=%d reply_us=%d carrier_port=%d stream_id=%d tcp_available=%t notsent_start=%d notsent_end=%d retrans_start=%d retrans_end=%d tcp_rtt_start_us=%d tcp_rtt_end_us=%d",
			&a.source, &a.queue, &a.open, &a.announce, &a.reply, &a.carrier, &stream, &tcpAvailable, &notSentStart, &notSentEnd, &retransStart, &retransEnd, &rttStart, &a.tcpRTT)
		if n == 14 {
			if !tcpAvailable {
				a.tcpRTT = 0
			}
			records = append(records, a)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return records
}

func asymmetricCommand(t *testing.T, name string, args ...string) string {
	t.Helper()
	output, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v: %s", name, strings.Join(args, " "), err, output)
	}
	return string(output)
}

func configureAsymmetricPath(t *testing.T, tunnel int, victims []int, scenario, seed string) {
	t.Helper()
	asymmetricCommand(t, "ip", "link", "set", "lo", "mtu", "1500")
	asymmetricCommand(t, "ethtool", "-K", "lo", "tso", "off", "gso", "off", "gro", "off")
	asymmetricCommand(t, "tc", "qdisc", "add", "dev", "lo", "handle", "ffff:", "ingress")
	type pathConfig struct {
		device, priority, delay, rate, loss string
		port                                int
		jitter                              string
	}
	normal := pathConfig{device: "bpnormal", priority: "20", delay: "20ms", rate: "200mbit", loss: "0%", port: tunnel}
	paths := []pathConfig{normal}
	for i, victim := range victims {
		path := normal
		path.device, path.priority, path.port = fmt.Sprintf("bpvictim%d", i), strconv.Itoa(10+i), victim
		switch scenario {
		case "baseline":
		case "loss":
			path.loss = "1%"
		case "loss-high":
			path.loss = "5%"
		case "near":
			paths[0].delay = "10ms"
		case "rtt80":
			path.delay = "40ms"
		case "rtt100":
			path.delay = "50ms"
		case "wan-equal", "wan-asymmetric":
			paths[0].rate, path.rate = "500mbit", "500mbit"
			paths[0].delay, path.delay = "5ms", "5ms"
			if scenario == "wan-asymmetric" {
				path.delay = "25ms"
			}
		case "rtt200", "steady32", "steady64", "steady128", "soak64":
			path.delay = "100ms"
		case "jitter":
			path.jitter = "5ms"
		case "multiple":
			path.delay = []string{"40ms", "50ms", "100ms"}[i]
		case "queue":
			path.rate = "1mbit"
		default:
			t.Fatalf("unknown scenario %q", scenario)
		}
		paths = append(paths, path)
	}
	for _, path := range paths {
		asymmetricCommand(t, "ip", "link", "add", path.device, "type", "ifb")
		asymmetricCommand(t, "ip", "link", "set", path.device, "mtu", "1500", "up")
		asymmetricCommand(t, "ethtool", "-K", path.device, "tso", "off", "gso", "off", "gro", "off")
		args := []string{"qdisc", "add", "dev", path.device, "root", "netem", "delay", path.delay}
		if path.jitter != "" {
			args = append(args, path.jitter)
		}
		limit := "1000"
		if path.rate == "500mbit" {
			limit = "8192"
		}
		args = append(args, "loss", path.loss, "rate", path.rate, "limit", limit, "seed", seed)
		asymmetricCommand(t, "tc", args...)
		for _, direction := range []string{"dport", "sport"} {
			asymmetricCommand(t, "tc", "filter", "add", "dev", "lo", "protocol", "ip", "parent", "ffff:", "prio", path.priority, "u32",
				"match", "ip", "protocol", "6", "0xff", "match", "ip", direction, strconv.Itoa(path.port), "0xffff",
				"action", "mirred", "egress", "redirect", "dev", path.device)
		}
	}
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
	wan := scenario == "wan-equal" || scenario == "wan-asymmetric"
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
	case "wan-equal", "wan-asymmetric":
		configureBoundedWSMux(server, client)
		probeDuration, probeWorkersCount = 30*time.Second, 8
	case "queue":
		// In the first run the same probe quota lasted 25–28 seconds on
		// main and about 8 seconds on the candidate. Keep the measurement
		// window comparable before evaluating bulk-goodput regression.
		probeDuration = 35 * time.Second
	case "steady32":
		poolSize, probeDuration = 32, time.Minute
	case "steady64":
		poolSize, probeDuration = 64, time.Minute
	case "steady128":
		poolSize, probeDuration = 128, time.Minute
	case "soak64":
		poolSize, probeDuration = 64, 3*time.Minute
	}
	client.ConnectionPool, client.WSMuxMaxSessions = poolSize, poolSize
	t.Setenv("BP_WSSMUX_TRACE_PORT", strconv.Itoa(entryPort))
	var trace *os.File
	var err error
	if path := os.Getenv("BP_ASYMMETRIC_TRACE"); path != "" {
		trace, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0644)
	} else {
		trace, err = os.CreateTemp(t.TempDir(), "admissions")
	}
	if err != nil {
		t.Fatal(err)
	}
	original := os.Stderr
	os.Stderr = trace
	t.Cleanup(func() { os.Stderr = original; trace.Close() })
	tun := runPair(t, server, client, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}

	// Identify the full pool and keep a stream on each carrier. The scaling
	// cases keep the same offered bulk workload and vary ready pool size.
	bulk := make(map[int]net.Conn)
	defer func() {
		for _, conn := range bulk {
			conn.Close()
		}
	}()
	for attempt := 0; len(bulk) < poolSize && attempt < poolSize*16; attempt++ {
		conn, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		port := conn.LocalAddr().(*net.TCPAddr).Port
		if err := wssmuxRecoveryEcho(conn, []byte("warmup")); err != nil {
			conn.Close()
			t.Fatal(err)
		}
		var carrier int
		waitWSSMuxRecoveryCondition(t, time.Second, "warmup admission trace", func() bool {
			for _, a := range readAsymmetricAdmissions(t, trace.Name()) {
				if a.source == port && a.carrier != 0 {
					carrier = a.carrier
					return true
				}
			}
			return false
		})
		if _, exists := bulk[carrier]; exists {
			conn.Close()
			time.Sleep(20 * time.Millisecond)
		} else {
			bulk[carrier] = conn
		}
	}
	if len(bulk) != poolSize {
		t.Fatalf("observed %d distinct data carriers, want %d", len(bulk), poolSize)
	}
	ports := make([]int, 0, len(bulk))
	for port := range bulk {
		ports = append(ports, port)
	}
	slices.Sort(ports)
	seed := os.Getenv("BP_ASYMMETRIC_SEED")
	seedNumber, err := strconv.Atoi(seed)
	if err != nil || seedNumber < 0 {
		t.Fatalf("invalid seed %q", seed)
	}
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
				if err := wssmuxRecoveryEcho(conn, payload); err != nil {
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

	type probe struct {
		port  int
		first time.Duration
		err   error
		at    time.Time
	}
	results := make([][]probe, probeWorkersCount)
	probeEnd := time.Now().Add(probeDuration)
	var probeWorkers sync.WaitGroup
	for worker := range results {
		probeWorkers.Go(func() {
			for i := 0; ; i++ {
				if probeDuration == 0 && i == minimumProbes/probeWorkersCount ||
					probeDuration != 0 && !time.Now().Before(probeEnd) {
					break
				}
				now := time.Now()
				p := probe{at: now}
				conn, err := net.DialTimeout("tcp", tun.Entry, 2*time.Second)
				if err == nil {
					p.port = conn.LocalAddr().(*net.TCPAddr).Port
					request := fmt.Appendf(nil, "short-connection-%d-%d", worker, i)
					err = conn.SetDeadline(now.Add(2 * time.Second))
					if err == nil {
						var n int
						n, err = conn.Write(request)
						if err == nil && n != len(request) {
							err = io.ErrShortWrite
						}
					}
					if err == nil {
						reply := make([]byte, len(request))
						_, err = io.ReadFull(conn, reply[:1])
						p.first = time.Since(now)
						if err == nil {
							_, err = io.ReadFull(conn, reply[1:])
						}
						if err == nil && !bytes.Equal(reply, request) {
							err = fmt.Errorf("probe echo mismatch")
						}
					}
					conn.Close()
				}
				p.err = err
				results[worker] = append(results[worker], p)
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	probeWorkers.Wait()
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
			terminal <- bulkResult{port: port, err: wssmuxRecoveryEcho(bulk[port], fmt.Appendf(nil, "bulk-final-%d", port))}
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
	for _, a := range records[traceStart:] {
		bySource[a.source] = append(bySource[a.source], a)
	}
	var latencies, queues, opens, replies, victimLatencies, tcpRTTs []int64
	perCarrier := make(map[int]int)
	var failed, timeouts, missing, extraTraces int
	probes := slices.Concat(results[:]...)
	slices.SortFunc(probes, func(a, b probe) int { return a.at.Compare(b.at) })
	count := len(probes)
	for _, p := range probes {
		if p.err != nil {
			failed++
			if e, ok := p.err.(net.Error); ok && e.Timeout() {
				timeouts++
			}
			t.Errorf("probe failed: %v", p.err)
			continue
		}
		latencies = append(latencies, p.first.Microseconds())
		traces := bySource[p.port]
		if len(traces) == 0 {
			missing++
			continue
		}
		a := traces[0]
		bySource[p.port] = traces[1:]
		perCarrier[a.carrier]++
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
	bulkGiB := float64(bulkBytes.Load()) / (1 << 30)
	t.Logf("ASYMMETRIC scenario=%s seed=%s probes=%d failed=%d timeouts=%d bulk_errors=%d bulk_workers=%d missing_trace=%d extra_trace=%d victim_probes=%d active_carriers=%d p50_us=%d p95_us=%d p99_us=%d victim_p99_us=%d queue_p99_us=%d open_p99_us=%d reply_p99_us=%d goodput_mbps=%.3f tcp_rtt_p50_us=%d tcp_rtt_p95_us=%d tcp_rtt_samples=%d elapsed_s=%.3f cpu_s=%.4f cpu_pct_one_core=%.3f cpu_s_per_gib=%.3f peak_rss_kib=%d",
		scenario, seed, count, failed, timeouts, failedBulk, len(bulkPorts), missing, extraTraces, len(victimLatencies), len(perCarrier), percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99),
		percentile(victimLatencies, 99), percentile(queues, 99), percentile(opens, 99), percentile(replies, 99), float64(bulkBytes.Load())*8/elapsed.Seconds()/1e6,
		percentile(tcpRTTs, 50), percentile(tcpRTTs, 95), len(tcpRTTs), elapsed.Seconds(), userCPU+systemCPU,
		(userCPU+systemCPU)*100/elapsed.Seconds(), (userCPU+systemCPU)/bulkGiB, after.Maxrss)
	t.Logf("CARRIER_COUNTS %v", perCarrier)
	for i := range victims {
		t.Log(asymmetricCommand(t, "tc", "-s", "qdisc", "show", "dev", fmt.Sprintf("bpvictim%d", i)))
	}
	if count < minimumProbes || failed > expectedProbeFailures || failedBulk > expectedBulkFailures ||
		len(bulkPorts) != 8 || len(latencies) < count-expectedProbeFailures || missing != 0 || extraTraces != 0 ||
		bulkBytes.Load() == 0 || len(tcpRTTs) != len(latencies) {
		t.Fatalf("incomplete workload: probes=%d successes=%d failed=%d bulk_errors=%d missing_trace=%d TCP_INFO=%d bulk_bytes=%d",
			count, len(latencies), failed, failedBulk, missing, len(tcpRTTs), bulkBytes.Load())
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
