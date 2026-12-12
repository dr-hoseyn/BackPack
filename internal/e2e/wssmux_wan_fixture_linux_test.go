//go:build linux

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

type asymmetricAdmission struct {
	source, carrier              int
	id                           uint64
	accepted                     int64
	queue, open, announce, reply int64
	tcpRTT                       int64
}

func readAsymmetricAdmissions(t *testing.T, path string) []asymmetricAdmission {
	t.Helper()
	return readAdmissionsAfter(t, path, 0)
}

func readAdmissionsAfter(t *testing.T, path string, offset int64) []asymmetricAdmission {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	var records []asymmetricAdmission
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if !bytes.HasPrefix(scanner.Bytes(), []byte("WSSMUX_ADMISSION ")) {
			continue
		}
		var a asymmetricAdmission
		var stream, notSentStart, notSentEnd, retransStart, retransEnd, rttStart int
		var tcpAvailable bool
		n, _ := fmt.Sscanf(scanner.Text(), "WSSMUX_ADMISSION source_port=%d queue_us=%d open_us=%d announce_us=%d reply_us=%d carrier_port=%d stream_id=%d tcp_available=%t notsent_start=%d notsent_end=%d retrans_start=%d retrans_end=%d tcp_rtt_start_us=%d tcp_rtt_end_us=%d id=%d accepted_us=%d",
			&a.source, &a.queue, &a.open, &a.announce, &a.reply, &a.carrier, &stream, &tcpAvailable, &notSentStart, &notSentEnd, &retransStart, &retransEnd, &rttStart, &a.tcpRTT, &a.id, &a.accepted)
		if n >= 14 {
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

const wanProbeTimeout = 2 * time.Second

var errWANProbeMismatch = errors.New("probe echo mismatch")

type wanProbe struct {
	port                     int
	at, ended                time.Time
	first, dial              time.Duration
	readBytes, expectedBytes int
	phase                    string
	err                      error
}

func runWANProbe(entry string, request []byte) wanProbe {
	return runWANProbeContext(context.Background(), entry, request)
}

func runWANProbeContext(ctx context.Context, entry string, request []byte) wanProbe {
	return runWANProbeWithHandoff(ctx, entry, request, nil, nil)
}

func runWANProbeWithHandoff(ctx context.Context, entry string, request []byte, dialer *net.Dialer, retain func(net.Conn, time.Time) bool) (p wanProbe) {
	p.at = time.Now()
	defer func() { p.ended = time.Now() }()
	p.phase = "dial"
	if dialer == nil {
		dialer = &net.Dialer{Timeout: wanProbeTimeout}
	}
	conn, err := dialer.DialContext(ctx, "tcp", entry)
	p.dial = time.Since(p.at)
	if err != nil {
		p.err = err
		return
	}
	var retained bool
	defer func() {
		if !retained {
			conn.Close()
		}
	}()
	if ctx.Done() != nil {
		closed := make(chan struct{})
		stop := context.AfterFunc(ctx, func() { conn.Close(); close(closed) })
		defer func() {
			if !stop() {
				<-closed
			}
		}()
	}
	p.port = conn.LocalAddr().(*net.TCPAddr).Port
	p.phase = "write"
	if p.err = conn.SetDeadline(p.at.Add(wanProbeTimeout)); p.err != nil {
		return
	}
	if n, err := conn.Write(request); err != nil || n != len(request) {
		p.err = err
		if p.err == nil {
			p.err = io.ErrShortWrite
		}
		return
	}
	p.phase = "read"
	p.readEcho(conn, request)
	if p.err == nil && retain != nil {
		retained = retain(conn, p.at)
	}
	return
}

func (p *wanProbe) readEcho(conn io.Reader, request []byte) {
	reply := make([]byte, len(request))
	// Timestamp the first successful read without forcing a second
	// syscall when the entire reply is already in the socket.
	// A partial read can carry its own error. ReadAtLeast with a one-byte
	// minimum would discard that error even for an incomplete echo.
	n, err := conn.Read(reply)
	p.first = time.Since(p.at)
	elapsed := p.first
	if n == len(reply) {
		err = nil // like ReadFull, a complete record satisfies this probe
	} else if err == nil {
		var rest int
		rest, err = io.ReadFull(conn, reply[n:])
		n += rest
		elapsed = time.Since(p.at)
	}
	p.readBytes, p.expectedBytes = n, len(reply)
	if n > 0 && err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	switch {
	case err != nil:
		p.err = err
	case !bytes.Equal(reply, request):
		p.err = errWANProbeMismatch
	case elapsed > wanProbeTimeout:
		// A reader can be scheduled after its socket deadline with
		// bytes already buffered. Never score a late echo as success.
		p.err = os.ErrDeadlineExceeded
	}
}

type wanStage struct {
	id                                      uint64
	source, carrier                         int
	accepted, at, rtt                       int64
	name                                    string
	pressure, ready, busy, draining, closed int
}

func parseWANStage(t *testing.T, line string) wanStage {
	t.Helper()
	var e wanStage
	n, err := fmt.Sscanf(line, "WSSMUX_STAGE source_port=%d id=%d accepted_us=%d at_us=%d stage=%s carrier_port=%d rank_rtt_us=%d pressure=%d ready=%d busy=%d draining=%d closed=%d",
		&e.source, &e.id, &e.accepted, &e.at, &e.name, &e.carrier, &e.rtt, &e.pressure, &e.ready, &e.busy, &e.draining, &e.closed)
	if n != 12 || err != nil {
		t.Fatalf("malformed admission stage: %q", line)
	}
	return e
}

func matchWANStage(p wanProbe, events []wanStage) (stage wanStage) {
	for _, e := range events {
		// The server records acceptance at millisecond precision.
		if e.accepted >= p.at.UnixMicro()-999 && e.accepted <= p.ended.UnixMicro() &&
			e.at <= p.ended.UnixMicro() && e.at >= stage.at {
			stage = e
		}
	}
	return
}

func wanTimeoutReason(p wanProbe, stage wanStage, lateReply bool) string {
	switch p.phase {
	case "dial":
		return "Probe Timeout"
	case "write":
		return "Write Timeout"
	}
	switch stage.name {
	case "selected", "write_timeout":
		return "Write Timeout"
	case "announced":
		return "Read Timeout"
	case "carrier_unavailable":
		return "Carrier Unavailable"
	case "accepted", "requeued", "expired", "rejected":
		if stage.ready+stage.busy == 0 {
			return "Carrier Unavailable"
		}
		return "Queue Wait"
	}
	if lateReply {
		return "Read Timeout"
	}
	return "Probe Timeout"
}

func asymmetricCommand(t *testing.T, name string, args ...string) string {
	t.Helper()
	output, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v: %s", name, strings.Join(args, " "), err, output)
	}
	return string(output)
}

func configureAsymmetricLink(t *testing.T) {
	t.Helper()
	asymmetricCommand(t, "ip", "link", "set", "lo", "mtu", "1500")
	asymmetricCommand(t, "ethtool", "-K", "lo", "tso", "off", "gso", "off", "gro", "off")
	asymmetricCommand(t, "tc", "qdisc", "add", "dev", "lo", "handle", "ffff:", "ingress")
}

func configureAsymmetricPath(t *testing.T, tunnel int, victims []int, scenario, seed string) {
	t.Helper()
	type pathConfig struct {
		device, priority, delay, rate, loss string
		peers                               []int
		jitter                              string
	}
	// Peer port zero matches every connection to the tunnel listener.
	normal := pathConfig{device: "bpnormal", priority: "20", delay: "20ms", rate: "200mbit", loss: "0%", peers: []int{0}}
	wan := scenario == "wan-equal" || scenario == "wan-asymmetric" || scenario == "wan-asymmetric-steady"
	if wan {
		normal.delay, normal.rate = "5ms", "500mbit"
	}
	if scenario == "stress" {
		normal.rate = "500mbit"
		normal.loss = os.Getenv("BP_WSSMUX_STRESS_LOSS")
	}
	paths := []pathConfig{normal}
	if wan && len(victims) != 0 {
		// The common route was installed before any sockets connected.
		paths = paths[:0]
	}
	for i, victim := range victims {
		path := normal
		path.device, path.priority, path.peers = fmt.Sprintf("bpvictim%d", i), strconv.Itoa(10+i), []int{victim}
		switch scenario {
		case "baseline":
		case "stress":
			if i != 0 {
				continue
			}
			path.delay, path.peers = "60ms", victims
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
		case "wan-equal", "wan-asymmetric", "wan-asymmetric-steady":
			// Start at the normal delay. The test changes the existing
			// qdisc in place after bulk traffic is active.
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
		for _, peer := range path.peers {
			for _, direction := range [][2]string{{"sport", "dport"}, {"dport", "sport"}} {
				filter := []string{"filter", "add", "dev", "lo", "protocol", "ip", "parent", "ffff:", "prio", path.priority, "u32",
					"match", "ip", "protocol", "6", "0xff", "match", "ip", direction[0], strconv.Itoa(tunnel), "0xffff"}
				if peer != 0 {
					// Loopback application sockets may reuse the same
					// ephemeral port as a carrier on a different tuple.
					filter = append(filter, "match", "ip", direction[1], strconv.Itoa(peer), "0xffff")
				}
				asymmetricCommand(t, "tc", append(filter, "action", "mirred", "egress", "redirect", "dev", path.device)...)
			}
		}
	}
}

func TestWSSMuxWANImpairmentScopesPeerPortToTunnel(t *testing.T) {
	if os.Getenv("BP_ASYMMETRIC_NETNS") != "1" {
		t.Skip("requires a disposable network namespace and netem")
	}
	configureAsymmetricLink(t)
	tunnel, application := startEchoBackend(t), startEchoBackend(t)
	tunnelPort := tunnel.listener.Addr().(*net.TCPAddr).Port
	dialer := net.Dialer{Timeout: 2 * time.Second, LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 2)}}
	local, err := dialer.Dial("tcp4", application.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	peerPort := local.LocalAddr().(*net.TCPAddr).Port
	configureAsymmetricPath(t, tunnelPort, []int{peerPort}, "rtt100", "42")
	packets := func() uint64 {
		var stats []struct {
			Kind    string `json:"kind"`
			Packets uint64 `json:"packets"`
		}
		output := asymmetricCommand(t, "tc", "-j", "-s", "qdisc", "show", "dev", "bpvictim0")
		if err := json.Unmarshal([]byte(output), &stats); err != nil {
			t.Fatalf("read netem counters: %v", err)
		}
		if len(stats) != 1 || stats[0].Kind != "netem" {
			t.Fatalf("unexpected victim qdisc: %s", output)
		}
		return stats[0].Packets
	}
	before := packets()
	if err := wssmuxRecoveryEcho(local, []byte("application socket")); err != nil {
		t.Fatal(err)
	}
	if after := packets(); after != before {
		t.Fatalf("application socket entered victim netem: %d packets", after-before)
	}
	// Use a second loopback address to bind the same numeric source port.
	dialer.LocalAddr = &net.TCPAddr{IP: net.IPv4(127, 0, 0, 3), Port: peerPort}
	carrier, err := dialer.Dial("tcp4", tunnel.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer carrier.Close()
	if err := wssmuxRecoveryEcho(carrier, []byte("carrier socket")); err != nil {
		t.Fatal(err)
	}
	if after := packets(); after <= before {
		t.Fatal("configured carrier did not enter victim netem")
	}
}

func prepareWANTrace(t *testing.T, entryPort int, path string) *os.File {
	t.Helper()
	t.Setenv("BP_WSSMUX_TRACE_PORT", strconv.Itoa(entryPort))
	var trace *os.File
	var err error
	if path != "" {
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
	return trace
}

const wanWarmupPayload = "warmup"

func warmWANPool(t *testing.T, tun *tunnel, trace *os.File, poolSize int) map[int]net.Conn {
	t.Helper()
	// Identify the full pool and keep a stream on each carrier. The scaling
	// cases keep the same offered bulk workload and vary ready pool size.
	bulk := make(map[int]net.Conn)
	t.Cleanup(func() {
		for _, conn := range bulk {
			conn.Close()
		}
	})
	for attempt := 0; len(bulk) < poolSize && attempt < poolSize*16; attempt++ {
		conn, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		port := conn.LocalAddr().(*net.TCPAddr).Port
		if err := wssmuxRecoveryEcho(conn, []byte(wanWarmupPayload)); err != nil {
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
	return bulk
}

// A complete echo should take a single read even when the probe records
// time to first byte. Leave the next handoff record untouched.
func TestWSSMuxStressProbeReads(t *testing.T) {
	for _, tc := range []struct {
		name, data   string
		chunk, calls int
		age          time.Duration
		want         error
	}{
		{"whole", "pingnext", 8, 1, 0, nil},
		{"fragmented", "pingnext", 2, 2, 0, nil},
		{"truncated", "pin", 1, 4, 0, io.ErrUnexpectedEOF},
		{"partial EOF", "p", 4, 2, 0, io.ErrUnexpectedEOF},
		{"empty", "", 4, 1, 0, io.EOF},
		{"mismatch", "pong", 4, 1, 0, errWANProbeMismatch},
		{"late", "ping", 4, 1, 3 * time.Second, os.ErrDeadlineExceeded},
		{"late mismatch", "pong", 4, 1, 3 * time.Second, errWANProbeMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &wanEchoReader{data: tc.data, chunk: tc.chunk}
			probe := wanProbe{at: time.Now().Add(-tc.age)}
			probe.readEcho(reader, []byte("ping"))
			if probe.expectedBytes != 4 || probe.readBytes != min(len(tc.data), 4) || !errors.Is(probe.err, tc.want) || reader.calls != tc.calls || probe.first < tc.age {
				t.Fatalf("read %d times, first=%v, error=%v, want %d reads and %v", reader.calls, probe.first, probe.err, tc.calls, tc.want)
			}
			if tc.want == nil && reader.data != "next" {
				t.Fatalf("trailing bytes %q", reader.data)
			}
		})
	}
}

type wanEchoReader struct {
	data         string
	chunk, calls int
}

func (r *wanEchoReader) Read(b []byte) (int, error) {
	r.calls++
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(b[:min(len(b), r.chunk)], r.data)
	r.data = r.data[n:]
	return n, nil
}

// A failing reader may return bytes and an error together. Never read past
// the failure in search of a successful echo.
type wanFailedRead struct{ calls int }

func (r *wanFailedRead) Read(b []byte) (int, error) {
	r.calls++
	if r.calls == 1 {
		return copy(b, "pi"), os.ErrDeadlineExceeded
	}
	return copy(b, "ng"), nil
}

func TestWSSMuxStressProbePartialTimeout(t *testing.T) {
	r := new(wanFailedRead)
	p := wanProbe{at: time.Now()}
	p.readEcho(r, []byte("ping"))
	if !os.IsTimeout(p.err) || r.calls != 1 || p.readBytes != 2 || p.expectedBytes != 4 {
		t.Fatalf("calls=%d, bytes=%d/%d, err=%v", r.calls, p.readBytes, p.expectedBytes, p.err)
	}
}
