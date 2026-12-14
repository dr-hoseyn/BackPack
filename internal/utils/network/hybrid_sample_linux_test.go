package network

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/xtaci/smux"
	"golang.org/x/sys/unix"
)

// Run one workload per process in the isolated namespaces from tools/hybrid.
// Keep both endpoints in this process for combined CPU and memory accounting.
type hybridPair struct {
	live         func() int
	auto         [2]*atomic.Bool
	open, accept func() (net.Conn, error)
	carrier      *net.TCPConn
	close        func()
}

// Inspect the accepted socket before handing it to TLS or smux. The
// underlying TCPConn must stay visible for strict MPTCP verification.
type labCCListener struct{ net.Listener }

func labExpectedCC(side string) string {
	// The auto-policy control keeps the listener fixed at BBR while
	// letting the real Hybrid dial policy choose the client algorithm.
	if side == "client" && os.Getenv("HY_AUDIT_MATRIX") == "1" && (os.Getenv("HY_AUTO_PAIR") == "default" || os.Getenv("HY_AUTO_PAIR") == "bulk-bbr") {
		return "cubic"
	}
	if os.Getenv("HY_AUDIT_MATRIX") == "1" && os.Getenv("HY_AUDIT_CC") == "bbr" {
		return "bbr"
	}
	return "cubic"
}

func labCheckCC(c net.Conn, side string) error {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return fmt.Errorf("expected TCP socket on %s, got %T", side, c)
	}
	cc := labCongestion(tcp)
	fmt.Printf("LAB_CC %s %s\n", side, cc)
	if want := labExpectedCC(side); cc != want {
		return fmt.Errorf("expected %s on %s, got %s", want, side, cc)
	}
	return nil
}

func (l labCCListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		if err = labCheckCC(c, "server"); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, err
}

func makeHybridPair(t *testing.T, mode string) hybridPair {
	controlled := os.Getenv("HY_ISOLATED") == "1" && os.Getenv("HY_CHECK_CUBIC") == "1"
	wrap := func(l net.Listener) net.Listener {
		if controlled {
			return labCCListener{l}
		}
		return l
	}

	if mode == "mptcpmux" {
		a, b, raw := comparisonPairWithSocket(t, mode, func(t *testing.T, multi bool) (net.Listener, string) {
			l, addr := pathListener(t, multi)
			return wrap(l), addr
		})
		if controlled {
			if err := labCheckCC(raw, "client"); err != nil {
				a.Close()
				b.Close()
				t.Fatal(err)
			}
		}
		return hybridPair{open: func() (net.Conn, error) { return a.OpenStream() }, accept: func() (net.Conn, error) { return b.AcceptStream() }, carrier: raw, close: func() { a.Close(); b.Close() }}
	}
	// hybrid-tcp isolates the framing and batching changes in lab tests.
	multi := mode != "wssmux" && mode != "hybrid-tcp"
	optimized := mode == "hybrid" || mode == "hybrid-tcp"
	l, addr := pathListener(t, multi)
	if multi {
		var err error
		l, err = RequireMPTCP(l)
		if err != nil {
			t.Fatal(err)
		}
	}
	l = wrap(l)
	t.Cleanup(func() { l.Close() })
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		cc := hybridCongestion(optimized)
		if controlled && os.Getenv("HY_AUTO_PAIR") == "" {
			cc = labExpectedCC("client")
		}
		c, err := tcpDialerVia(ctx, &Outbound{MPTCP: multi, MPTCPRequired: multi}, addr, 10*time.Second, 30*time.Second, true, 1, 0, 0, 0, false, cc)
		if err == nil && controlled {
			if err = labCheckCC(c, "client"); err != nil {
				c.Close()
				return nil, err
			}
		}
		return c, err
	}
	if mode == "mptcp" {
		return hybridPair{open: func() (net.Conn, error) { return dial(t.Context(), "", "") }, accept: l.Accept, close: func() { l.Close() }}
	}
	var raw *net.TCPConn
	if optimized {
		l = HybridRecordListener{l}
	}
	server, client, _ := announcementPairWithDial(t, true, true, l, addr, func(ctx context.Context, n, a string) (net.Conn, error) {
		c, e := dial(ctx, n, a)
		if e == nil {
			raw = c.(*net.TCPConn)
			if mode == "hybrid" {
				c = hybridClientRecords(c)
			} else if optimized {
				c = &hybridRecordConn{Conn: c}
			}
		}
		return c, e
	})
	window := 1 << 20
	if value := os.Getenv("HY_STREAM_WINDOW"); value != "" {
		var err error
		window, err = strconv.Atoi(value)
		if err != nil || window < 65536 || window > 32<<20 {
			t.Fatal("invalid stream window")
		}
	}
	cfg := WSMuxSessionConfig(2, MuxSettings{MaxFrameSize: hybridFrameSize(t), MaxReceiveBuffer: 32 << 20, MaxStreamBuffer: window}, true)
	wire := WSMuxAnnouncementStream(server)
	peerWire := WSMuxStream(client)
	peerCfg := *cfg
	if optimized {
		// Run the same role-specific configuration as independent peers.
		EnableHybridBatching(cfg, wire)
		EnableHybridBatching(&peerCfg, peerWire)
		if os.Getenv("HY_ISOLATED") == "1" {
			t.Logf("yield opener=%t responder=%t", cfg.YieldForBatch, peerCfg.YieldForBatch)
			t.Logf("sender opener=%t/%t responder=%t/%t", cfg.DirectBatch, cfg.OwnMediumWrites, peerCfg.DirectBatch, peerCfg.OwnMediumWrites)
		}
	}
	a, err := NewWatchedWSMuxSession(wire, server.NetConn(), cfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewWatchedWSMuxSession(peerWire, client.NetConn(), &peerCfg, smux.Server, nil)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	return hybridPair{open: func() (net.Conn, error) { return a.OpenStream() }, accept: func() (net.Conn, error) { return b.AcceptStream() }, carrier: raw, close: func() { a.Close(); b.Close(); l.Close() }, live: a.NumStreams, auto: [2]*atomic.Bool{cfg.DelayedWrites, peerCfg.DelayedWrites}}
}

func hybridPaths(c *net.TCPConn) ([]mptcpmux.Path, error) {
	for end := time.Now().Add(5 * time.Second); ; {
		paths, err := mptcpmux.Inspect(c)
		if err != nil || len(paths) >= 2 || (len(paths) == 1 && os.Getenv("HY_SINGLE_PATH") == "1" && os.Getenv("HY_ISOLATED") == "1") {
			return paths, err
		}
		if time.Now().After(end) {
			return nil, fmt.Errorf("second subflow missing: %+v", paths)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func procValue(file, key string) int64 {
	b, err := os.ReadFile(file)
	if err == nil {
		for l := range strings.SplitSeq(string(b), "\n") {
			if strings.HasPrefix(l, key+":") {
				n, err := strconv.ParseInt(strings.Fields(l)[1], 10, 64)
				if err == nil {
					return n
				}
			}
		}
	}
	return -1
}

// Both namespaces belong exclusively to this sample. Read the peer's
// counters on a disposable thread, just as pathListener creates its socket.
func hybridCounters() map[string]int64 {
	out := make(map[string]int64)
	for _, file := range []string{"snmp", "netstat"} {
		data, _ := os.ReadFile("/proc/thread-self/net/" + file)
		lines := strings.Split(string(data), "\n")
		for i := 0; i+1 < len(lines); i += 2 {
			keys, vals := strings.Fields(lines[i]), strings.Fields(lines[i+1])
			if len(keys) != len(vals) {
				continue
			}
			for j, k := range keys {
				switch k {
				case "RetransSegs", "TCPOFOQueue", "TCPRcvCoalesce", "OFOQueue", "TCPTimeouts", "TCPLossProbes", "TCPLossProbeRecovery", "TCPSpuriousRTOs", "TCPFastRetrans", "MPJoinAckRx", "MPJoinSynRx", "MPFallbackTokenInit", "MPCapableFallbackSYNACK", "MPCapableFallbackACK":
					if v, e := strconv.ParseInt(vals[j], 10, 64); e == nil {
						out[keys[0]+k] = v
					}
				}
			}
		}
	}
	return out
}
func hybridSnapshot() map[string]int64 {
	m := hybridCounters()
	ch := make(chan map[string]int64, 1)
	go func() {
		runtime.LockOSThread()
		f, e := os.Open("/run/netns/bpserver")
		if e != nil {
			ch <- nil
			return
		}
		defer f.Close()
		if unix.Setns(int(f.Fd()), unix.CLONE_NEWNET) != nil {
			ch <- nil
			return
		}
		ch <- hybridCounters()
	}()
	peer := <-ch
	for k := range m {
		if v, ok := peer[k]; ok {
			m[k] += v
		} else {
			delete(m, k)
		}
	}
	return m
}

type hybridWorker struct {
	ops, bytes int64
	longest    time.Duration
	stalls     [4]int64
	lat        []time.Duration
	err        error
	raw        *net.TCPConn
}

// Count every completed operation, including those outside the latency ring.
var stallLimits = [...]int{100, 250, 500, 1000}

func (r *hybridWorker) recordDuration(d time.Duration) {
	r.longest = max(r.longest, d)
	for i, ms := range stallLimits {
		if d < time.Duration(ms)*time.Millisecond {
			break
		}
		r.stalls[i]++
	}
}

func TestHybridStallLimits(t *testing.T) {
	var r hybridWorker
	for _, ms := range []int{99, 100, 249, 250, 499, 500, 999, 1000, 2000} {
		r.recordDuration(time.Duration(ms) * time.Millisecond)
	}
	if r.stalls != [4]int64{8, 6, 4, 2} || r.longest != 2*time.Second {
		t.Fatalf("counts %v longest %s", r.stalls, r.longest)
	}
}

func hybridExchange(c net.Conn, p, q []byte, id int, seq int64) error {
	binary.LittleEndian.PutUint64(p, uint64(id)<<40|uint64(seq))
	if n, err := c.Write(p); err != nil {
		return err
	} else if n != len(p) {
		return io.ErrShortWrite
	}
	if _, err := io.ReadFull(c, q); err != nil {
		return err
	}
	if !bytes.Equal(p, q) {
		return fmt.Errorf("corruption on worker %d op %d", id, seq)
	}
	return nil
}

func hybridEcho(c net.Conn, size int) {
	defer c.Close()
	b := make([]byte, min(size, 65536))
	for {
		n, e := c.Read(b)
		if n > 0 {
			if w, err := c.Write(b[:n]); err != nil || w != n {
				return
			}
		}
		if e != nil {
			return
		}
	}
}

// A one-way run uses the ordinary verified echo for setup, then transfers
// ownership of the accepted socket to the worker identified in that echo.
// The client is the opener in native mode and the acceptor for reverse mux.
func bindTransfer(c net.Conn, size int, peers []chan net.Conn) {
	b := make([]byte, size)
	c.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := io.ReadFull(c, b); err != nil {
		c.Close()
		return
	}
	key := binary.LittleEndian.Uint64(b)
	id := int(key >> 40)
	if id >= len(peers) || key != uint64(id)<<40 {
		c.Close()
		return
	}
	select {
	case peers[id] <- c:
	default:
		c.Close()
		return
	}
	if n, err := c.Write(b); err != nil || n != len(b) {
		c.Close()
	}
}

type transferCount struct {
	blocks int64
	err    error
}

// Read and verify every block independently of the sender. Zero is a
// final full block so neither side needs half-close to signal the drain.
func verifyTransfer(c io.Reader, b, body []byte, id int) transferCount {
	base := uint64(id) << 40
	var count int64
	for {
		if _, err := io.ReadFull(c, b); err != nil {
			return transferCount{count, err}
		}
		seq := binary.LittleEndian.Uint64(b)
		if !bytes.Equal(b[8:], body) {
			return transferCount{count, fmt.Errorf("worker %d body corruption after %d", id, count)}
		}
		if seq == base {
			return transferCount{count, nil}
		}
		if seq != base|uint64(count+1) {
			return transferCount{count, fmt.Errorf("worker %d unexpected sequence %d after %d", id, seq, count)}
		}
		count++
	}
}

func (r *hybridWorker) transfer(send, recv net.Conn, p, q []byte, id int, end time.Time) {
	deadline := end.Add(30 * time.Second)
	send.SetDeadline(deadline)
	recv.SetDeadline(deadline)
	drained := make(chan transferCount, 1)
	// Keep independent reference bytes even if a transport mutates the input.
	expected := bytes.Clone(p[8:])
	go func() {
		result := verifyTransfer(recv, q, expected, id)
		if result.err != nil {
			recv.Close()
			send.Close()
		}
		drained <- result
	}()
	for {
		at := time.Now()
		last := r.ops > 0 && !at.Before(end)
		seq := r.ops + 1
		if last {
			seq = 0
		}
		binary.LittleEndian.PutUint64(p, uint64(id)<<40|uint64(seq))
		n, err := send.Write(p)
		if err == nil && n != len(p) {
			err = io.ErrShortWrite
		}
		if err != nil {
			r.err = err
			recv.Close()
			break
		}
		if last {
			break
		}
		elapsed := time.Since(at)
		r.recordDuration(elapsed)
		r.lat[r.ops%int64(len(r.lat))] = elapsed
		r.ops++
	}
	result := <-drained
	if result.err != nil {
		r.err = result.err
	}
	if r.err == nil && result.blocks != r.ops {
		r.err = fmt.Errorf("worker %d sent %d received %d", id, r.ops, result.blocks)
	}
	if r.err == nil {
		r.bytes = result.blocks * int64(len(p))
	}
}

// Start the optional impairment after all handshakes and verified warmups.
// Keep cold-start loss runs separate so setup failures stay visible.
func applyHybridLabLoss() error {
	value := os.Getenv("HY_LAB_LOSS")
	if value == "" {
		return nil
	}
	seed, err := strconv.Atoi(os.Getenv("HY_LAB_SEED"))
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_CASE") != "loss" ||
		!slices.Contains([]string{"0", "1", "5"}, value) || err != nil || seed < 1 || seed > 1000000 {
		return fmt.Errorf("invalid isolated loss settings")
	}
	for i, ns := range []string{"bpclient", "bpserver"} {
		dev := []string{"c1", "s1"}[i]
		args := []string{"netns", "exec", ns, "tc", "qdisc", "replace", "dev", dev, "root", "netem", "delay", "4ms", "2ms", "loss", value + "%", "rate", "60mbit", "seed", strconv.Itoa(seed + 523*i)}
		if b, err := exec.Command("ip", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("netem on %s: %w %s", ns, err, b)
		}
		b, err := exec.Command("ip", "netns", "exec", ns, "tc", "qdisc", "show", "dev", dev).CombinedOutput()
		if err != nil {
			return fmt.Errorf("read netem on %s: %w", ns, err)
		}
		fmt.Printf("LAB_NETEM %s %s", ns, b)
	}
	return nil
}

func TestHybridRejectInvalidLabLoss(t *testing.T) {
	t.Setenv("HY_LAB_LOSS", "5")
	t.Setenv("HY_LAB_SEED", "1")
	t.Setenv("HY_CASE", "loss")
	t.Setenv("HY_ISOLATED", "")
	if applyHybridLabLoss() == nil {
		t.Fatal("unisolated setup accepted")
	}
	t.Setenv("HY_ISOLATED", "1")
	t.Setenv("HY_LAB_LOSS", "25")
	if applyHybridLabLoss() == nil {
		t.Fatal("unexpected loss accepted")
	}
}

// Sample the client's actual kernel choice before the timed interval.
// The requested algorithm can differ from what a socket accepted.
func labCongestion(c *net.TCPConn) string {
	if c == nil {
		return ""
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return "unknown"
	}
	var active string
	if err := raw.Control(func(fd uintptr) {
		active, _ = unix.GetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION)
	}); err != nil || active == "" {
		return "unknown"
	}
	return active
}

// Run a separate cohort on two real carriers before assigning the timed
// streams. All mux profiles use this warmup. Only Auto consumes its decision.
func hybridPilot(t *testing.T, pool []hybridPair, n, size int, paced bool, ceiling int, peers []chan net.Conn, upload bool) int {
	conns := make([]net.Conn, n)
	var ends []net.Conn
	if peers != nil {
		ends = make([]net.Conn, n)
	}
	for i := range conns {
		c, err := pool[i%len(pool)].open()
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		conns[i] = c
		if err := c.SetDeadline(time.Now().Add(25 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if peers != nil {
			if err := hybridExchange(c, make([]byte, size), make([]byte, size), i, 0); err != nil {
				t.Fatal(err)
			}
			select {
			case ends[i] = <-peers[i]:
				defer ends[i].Close()
			default:
				t.Fatalf("missing pilot peer %d", i)
			}
		}
	}
	var policy HybridPool
	target := 2
	for tick := 0; tick < 2; tick++ {
		var wg sync.WaitGroup
		var delivered atomic.Int64
		start := time.Now()
		for id, c := range conns {
			wg.Go(func() {
				p, q := make([]byte, size), make([]byte, size)
				if peers != nil {
					// Use a verified one-way transfer so the first decision observes
					// the same flow direction and concurrency as the timed cohort.
					send, recv := c, ends[id]
					if upload {
						send, recv = recv, send
					}
					for i := range p {
						p[i] = byte(id + i)
					}
					r := hybridWorker{lat: make([]time.Duration, 1)}
					r.transfer(send, recv, p, q, id, start.Add(time.Second))
					if r.err != nil {
						t.Error(r.err)
						return
					}
					delivered.Add(r.bytes)
					return
				}
				for k := int64(0); time.Since(start) < time.Second; k++ {
					if paced {
						time.Sleep(time.Until(start.Add(time.Duration(k) * 10 * time.Millisecond)))
					}
					if err := hybridExchange(c, p, q, id, k+1); err != nil {
						t.Error(err)
						return
					}
					delivered.Add(int64(size) * 2)
				}
			})
		}
		wg.Wait()
		if t.Failed() {
			t.FailNow()
		}
		now := time.Now()
		mbps := int(float64(delivered.Load()) * 8 / now.Sub(start).Seconds() / 1e6)
		if pool[0].auto[0] != nil {
			var window HybridWindow
			for _, pair := range pool {
				window.Add(pair.carrier, pair.live())
			}
			next, valid := policy.Target(now, window, mbps, 2, ceiling)
			if !valid {
				t.Fatalf("no path evidence: %+v", window)
			}
			target = next
			t.Logf("auto tick=%d streams=%d observed=%d delayed=%d Mbps=%d target=%d", tick+1, window.streams, window.measured, window.delayed, mbps, target)
		}
	}
	return target
}

func TestHybridSample(t *testing.T) {
	mode, scenario := os.Getenv("HY_MODE"), os.Getenv("HY_CASE")
	if mode == "" {
		t.Skip("run tools/hybrid/run.sh")
	}
	n, _ := strconv.Atoi(os.Getenv("HY_N"))
	size, _ := strconv.Atoi(os.Getenv("HY_SIZE"))
	duration, err := time.ParseDuration(os.Getenv("HY_TIME"))
	if err != nil || duration < time.Second || duration > 8*time.Minute || n < 1 || n > 50000 || size < 8 || size > 65536 || !slices.Contains([]string{"wssmux", "mptcp", "hybrid", "mptcpmux", "hybrid-old"}, mode) {
		t.Fatal("invalid workload")
	}
	if scenario == "failure" && os.Getenv("HY_ISOLATED") != "1" {
		t.Fatal("requires isolated fixture")
	}
	runtime.GC()
	var init, readyMem, before, after runtime.MemStats
	runtime.ReadMemStats(&init)
	startSetup := time.Now()
	count := 1
	if value := os.Getenv("HY_CARRIERS"); value != "" && mode != "mptcp" {
		count, err = strconv.Atoi(value)
		if err != nil || count < 1 || count > 64 {
			t.Fatal("invalid carrier count")
		}
		count = min(n, count)
	}
	var peers []chan net.Conn
	if slices.Contains([]string{"upload", "download", "uploadSingle", "downloadSingle"}, scenario) {
		peers = make([]chan net.Conn, n)
		for i := range peers {
			peers[i] = make(chan net.Conn, 1)
		}
	}
	pool := make([]hybridPair, 0, count)
	var echo sync.WaitGroup
	// Run after all acceptors exit. A failed warm-up may have published
	// a socket before the opening worker could take ownership of it.
	if peers != nil {
		t.Cleanup(func() {
			for _, pending := range peers {
				select {
				case c := <-pending:
					c.Close()
				default:
				}
			}
		})
	}
	t.Cleanup(echo.Wait)
	addPair := func() {
		pair := makeHybridPair(t, mode)
		pool = append(pool, pair)
		t.Cleanup(pair.close)
		echo.Go(func() {
			for {
				c, e := pair.accept()
				if e != nil {
					return
				}
				echo.Go(func() {
					if peers != nil {
						bindTransfer(c, size, peers)
						return
					}
					hybridEcho(c, size)
				})
			}
		})
	}
	var pilotTime time.Duration
	if os.Getenv("HY_PILOT") == "1" && os.Getenv("HY_ISOLATED") == "1" && count >= 2 && (scenario == "loss" || scenario == "paced" || peers != nil) {
		addPair()
		addPair()
		start := time.Now()
		target := hybridPilot(t, pool, n, size, scenario == "paced", count, peers, scenario == "upload" || scenario == "uploadSingle")
		pilotTime = time.Since(start)
		if pool[0].auto[0] != nil {
			count = target
		}
		t.Logf("selected carriers=%d", count)
	}
	for len(pool) < count {
		addPair()
	}
	pair := pool[0]
	rows := make([]hybridWorker, n)
	var ready, workers sync.WaitGroup
	var start, end time.Time
	progress := make([]atomic.Int64, n)
	release, finish := make(chan struct{}), make(chan struct{})
	sem := make(chan struct{}, 64)
	ready.Add(n)
	var finished sync.WaitGroup
	finished.Add(n)
	var failed atomic.Bool
	for i := range rows {
		sem <- struct{}{}
		workers.Go(func() {
			index := i
			if scenario == "mixed" {
				index = i/4 + i%4
			}
			pair := pool[index%len(pool)]
			r := &rows[i]
			z := size
			if scenario == "mixed" {
				z = []int{64, 512, 4096, 65536}[i%4]
			}
			p, q := make([]byte, z), make([]byte, z)
			for k := range p {
				p[k] = byte(i + k)
			}
			r.lat = make([]time.Duration, max(4, 65536/n))
			var c, peer net.Conn
			defer func() {
				if peer != nil {
					peer.Close()
				}
				if c != nil {
					c.Close()
				}
			}()
			if !failed.Load() {
				c, r.err = pair.open()
				if r.err == nil && mode == "mptcp" {
					r.raw = c.(*net.TCPConn)
					_, r.err = hybridPaths(r.raw)
				}
				if r.err == nil {
					c.SetDeadline(time.Now().Add(20 * time.Second))
					r.err = hybridExchange(c, p, q, i, 0)
					if r.err == nil && peers != nil {
						select {
						case peer = <-peers[i]:
						default:
							r.err = fmt.Errorf("missing transfer peer %d", i)
						}
					}
				}
				if r.err != nil {
					failed.Store(true)
				}
			}
			<-sem
			ready.Done()
			<-release
			defer func() { finished.Done(); <-finish }()
			if failed.Load() || scenario == "idle" {
				return
			}
			if peer != nil {
				send, recv := c, peer
				upload := scenario == "upload" || scenario == "uploadSingle"
				if upload != (mode == "mptcp") {
					send, recv = recv, send
				}
				r.transfer(send, recv, p, q, i, end)
				return
			}
			if scenario == "churn" {
				c.Close()
				c = nil
			}
			for {
				if scenario == "paced" || scenario == "paced25k" || scenario == "pacedSingle" || scenario == "pacedBulk" || scenario == "pacedNear" {
					due := start.Add(time.Duration(r.ops) * 10 * time.Millisecond)
					switch scenario {
					case "pacedSingle":
						due = start.Add(time.Duration(r.ops) * time.Millisecond)
					case "pacedNear":
						// Compute from the operation index to avoid accumulating rounding drift.
						due = start.Add(time.Duration(r.ops) * time.Second / 900)
					case "pacedBulk":
						due = start.Add(time.Duration(r.ops) * 4 * time.Millisecond)
					case "paced25k":
						// One echo per stream per second in 25 evenly spaced
						// cohorts. Use an odd cohort count to spread each burst
						// across both carriers and both stream-ID parities.
						due = start.Add(time.Duration(i%25)*40*time.Millisecond + time.Duration(r.ops)*time.Second)
					}
					if !due.Before(end) {
						break
					}
					time.Sleep(time.Until(due))
				} else if r.ops > 0 && !time.Now().Before(end) {
					break
				}
				at := time.Now()
				if c == nil {
					c, r.err = pair.open()
					if r.err != nil {
						return
					}
				}
				c.SetDeadline(at.Add(30 * time.Second))
				if r.err = hybridExchange(c, p, q, i, r.ops+1); r.err != nil {
					return
				}
				if scenario == "churn" {
					c.Close()
					c = nil
				}
				latency := time.Since(at)
				r.recordDuration(latency)
				r.lat[r.ops%int64(len(r.lat))] = latency
				r.ops++
				r.bytes += int64(z) * 2
				if scenario == "failure" {
					progress[i].Add(1)
				}
			}
		})
	}
	ready.Wait()
	var raw *net.TCPConn
	if pair.carrier != nil && mode != "wssmux" {
		raw = pair.carrier
	} else if mode == "mptcp" {
		raw = rows[0].raw
	}
	result := map[string]any{"case": scenario, "mode": mode, "n": n, "size": size, "window_s": duration.Seconds(), "go": runtime.Version(), "procs": runtime.GOMAXPROCS(0)}
	if peers != nil {
		result["verified_transfer"] = true
		result["latency_kind"] = "write"
	}
	result["frame_limit"] = hybridFrameSize(t)
	if pilotTime != 0 {
		result["pilot_s"] = pilotTime.Seconds()
	}
	if mode == "wssmux" || mode == "hybrid" || mode == "hybrid-old" {
		result["ws_read_buffer"] = wsReadBufferSize
	}
	if mode == "hybrid" && os.Getenv("HY_ISOLATED") == "1" {
		result["yield_policy"] = os.Getenv("BP_HYBRID_YIELD")
		result["direct_batch"] = os.Getenv("BP_HYBRID_DIRECT") == "1"
	}
	if pair.carrier != nil {
		for _, p := range pool {
			cc := labCongestion(p.carrier)
			if prev, ok := result["client_cc"]; ok && prev != cc {
				result["client_cc"] = "mixed"
				break
			}
			result["client_cc"] = cc
		}
	} else if raw != nil {
		result["client_cc"] = labCongestion(raw)
	}
	result["carriers"] = count
	if mode == "mptcp" {
		result["carriers"] = n
	}
	if raw != nil && !failed.Load() {
		var all [][]mptcpmux.Path
		for i, pair := range pool {
			c := pair.carrier
			if mode == "mptcp" {
				c = raw
			}
			paths, e := hybridPaths(c)
			if e != nil {
				t.Errorf("carrier %d: %v", i, e)
				failed.Store(true)
				break
			}
			all = append(all, paths)
			if i == 0 {
				result["initial_paths"] = paths
			}
		}
		if count > 1 {
			result["initial_carrier_paths"] = all
		}
	}
	if !failed.Load() {
		if err := applyHybridLabLoss(); err != nil {
			t.Error(err)
			failed.Store(true)
		}
	}
	if failed.Load() {
		fmt.Printf("SETUP_COUNTERS %v\n", hybridSnapshot())
		close(release)
		close(finish)
		workers.Wait()
		for i, r := range rows {
			if r.err != nil {
				t.Fatalf("setup worker %d: %v", i, r.err)
			}
		}
		t.Fatal("setup failed")
	}
	runtime.GC()
	runtime.ReadMemStats(&readyMem)
	result["setup_s"] = time.Since(startSetup).Seconds()
	result["setup_B_per_conn"] = float64(readyMem.TotalAlloc-init.TotalAlloc) / float64(n)
	result["ready_heap_B"] = readyMem.HeapAlloc
	result["setup_allocs_per_conn"] = float64(readyMem.Mallocs-init.Mallocs) / float64(n)
	result["available_kB_at_ready"] = procValue("/proc/meminfo", "MemAvailable")
	counters := hybridSnapshot()
	// These are Linux process I/O accounting counters, not a count of
	// all syscalls. Probe outside the Go allocation and CPU interval.
	reads, writes := procValue("/proc/self/io", "syscr"), procValue("/proc/self/io", "syscw")
	runtime.ReadMemStats(&before)
	var usageStart, usageEnd unix.Rusage
	haveUsage := unix.Getrusage(unix.RUSAGE_SELF, &usageStart) == nil
	cpu := mptcpmux.Snapshot().CPUSeconds
	start = time.Now()
	end = start.Add(duration)
	close(release)
	if scenario == "failure" {
		time.Sleep(time.Until(start.Add(duration / 4)))
		link := func(state string) {
			if b, e := exec.Command("ip", "link", "set", "c1", state).CombinedOutput(); e != nil {
				t.Errorf("link %s: %v %s", state, e, b)
			}
		}
		link("down")
		time.Sleep(250 * time.Millisecond)
		down := make([]int64, n)
		for i := range down {
			down[i] = progress[i].Load()
		}
		time.Sleep(time.Until(start.Add(3 * duration / 4)))
		var during int64
		least := int64(1 << 62)
		for i, v := range down {
			diff := progress[i].Load() - v
			during += diff
			if diff < least {
				least = diff
			}
		}
		result["outage_ops"] = during
		result["min_outage_ops"] = least
		if raw != nil {
			paths, e := mptcpmux.Inspect(raw)
			if e != nil {
				t.Error(e)
			} else {
				result["outage_paths"] = paths
			}
		}
		link("up")
		if raw != nil && least == 0 {
			t.Error("at least one stream stalled during primary outage")
		}
	} else {
		time.Sleep(duration / 2)
	}
	fds, fdErr := os.ReadDir("/proc/self/fd")
	if fdErr == nil {
		result["fds"] = len(fds) - 1
	}
	result["goroutines"] = runtime.NumGoroutine()
	rss := procValue("/proc/self/status", "VmRSS")
	if rss >= 0 {
		result["rss_MiB"] = float64(rss) / 1024
		result["rss_B_per_conn"] = float64(rss*1024) / float64(n)
	}
	if scenario == "idle" {
		time.Sleep(time.Until(end))
	}
	finished.Wait()
	seconds := time.Since(start).Seconds()
	cpu = mptcpmux.Snapshot().CPUSeconds - cpu
	if haveUsage && unix.Getrusage(unix.RUSAGE_SELF, &usageEnd) == nil {
		result["kernel_cores"] = float64(usageEnd.Stime.Nano()-usageStart.Stime.Nano()) / 1e9 / seconds
		result["user_cores"] = float64(usageEnd.Utime.Nano()-usageStart.Utime.Nano()) / 1e9 / seconds
		result["voluntary_switches"] = usageEnd.Nvcsw - usageStart.Nvcsw
		result["involuntary_switches"] = usageEnd.Nivcsw - usageStart.Nivcsw
	}
	runtime.ReadMemStats(&after)
	result["heap_inuse_MiB"] = float64(after.HeapInuse) / (1 << 20)
	result["stack_MiB"] = float64(after.StackInuse) / (1 << 20)
	result["heap_idle_MiB"] = float64(after.HeapIdle-after.HeapReleased) / (1 << 20)
	result["ready_heap_MiB"] = float64(readyMem.HeapAlloc) / (1 << 20)
	for k, base := range map[string]int64{"syscr": reads, "syscw": writes} {
		if count := procValue("/proc/self/io", k); base >= 0 && count >= base {
			result[k+"_s"] = float64(count-base) / seconds
		}
	}
	result["elapsed_s"] = seconds
	if pool[0].auto[0] != nil {
		high := 0
		for _, p := range pool {
			for _, flag := range p.auto {
				if flag.Load() {
					high++
				}
			}
		}
		result["auto_delayed_peers"] = high
	}
	result["cpu_cores"] = cpu / seconds
	result["cpu_pct"] = cpu * 100 / seconds
	result["heap_MiB"] = float64(after.HeapAlloc) / (1 << 20)
	result["gc"] = after.NumGC - before.NumGC
	result["gc_pause_ms"] = float64(after.PauseTotalNs-before.PauseTotalNs) / 1e6
	for k, v := range hybridSnapshot() {
		if old, ok := counters[k]; ok {
			result[k] = v - old
		}
	}
	if raw != nil && (scenario != "churn" || mode != "mptcp") {
		paths, e := mptcpmux.Inspect(raw)
		if e != nil {
			t.Error(e)
		} else {
			result["final_paths"] = paths
		}
		if mode == "mptcp" {
			total, minPaths := 0, 100
			for _, r := range rows {
				paths, e := mptcpmux.Inspect(r.raw)
				if e != nil {
					t.Error(e)
					break
				}
				total += len(paths)
				minPaths = min(minPaths, len(paths))
			}
			result["subflows"] = total
			result["min_paths"] = minPaths
		} else {
			total := len(paths)
			all := [][]mptcpmux.Path{paths}
			for _, p := range pool[1:] {
				extra, e := mptcpmux.Inspect(p.carrier)
				if e != nil {
					t.Error(e)
					break
				}
				total += len(extra)
				all = append(all, extra)
			}
			if count > 1 {
				result["final_carrier_paths"] = all
			}
			result["subflows"] = total
		}
	} else if mode == "wssmux" {
		result["subflows"] = 0
	}
	close(finish)
	workers.Wait()
	var ops, bytes int64
	var longest time.Duration
	var stalls [len(stallLimits)]int64
	var lat []time.Duration
	errors := 0
	for i, r := range rows {
		if r.err != nil || (r.ops == 0 && scenario != "idle") {
			if errors < 3 {
				t.Errorf("worker %d after %d: %v", i, r.ops, r.err)
			}
			errors++
		}
		longest = max(longest, r.longest)
		for j, v := range r.stalls {
			stalls[j] += v
		}
		ops += r.ops
		bytes += r.bytes
		lat = append(lat, r.lat[:min(int(r.ops), len(r.lat))]...)
	}
	if scenario == "mixed" {
		for group, z := range []int{64, 512, 4096, 65536} {
			var samples []time.Duration
			var delivered int64
			for i := group; i < len(rows); i += 4 {
				r := &rows[i]
				samples = append(samples, r.lat[:min(int(r.ops), len(r.lat))]...)
				delivered += r.bytes
			}
			if len(samples) > 0 {
				slices.Sort(samples)
				result[fmt.Sprintf("p99_%d_ms", z)] = float64(samples[(len(samples)*99-1)/100]) / 1e6
				result[fmt.Sprintf("Mbps_%d", z)] = float64(delivered) * 8e-6 / seconds
			}
		}
	}
	result["errors"] = errors
	result["ops"] = ops
	if peers != nil {
		result["verified_bytes"] = bytes
	}
	result["Mbps"] = float64(bytes) * 8e-6 / seconds
	if ops > 0 {
		result["max_ms"] = float64(longest) / 1e6
		for i, ms := range stallLimits {
			result[fmt.Sprintf("stalls_ge_%dms", ms)] = stalls[i]
			result[fmt.Sprintf("per10k_ge_%dms", ms)] = 10000 * float64(stalls[i]) / float64(ops)
		}
		result["latency_samples"] = len(lat)
		result["cpu_per_Gbps"] = cpu * 1e9 / (8 * float64(bytes))
		result["allocs_op"] = float64(after.Mallocs-before.Mallocs) / float64(ops)
		result["B_op"] = float64(after.TotalAlloc-before.TotalAlloc) / float64(ops)
		slices.Sort(lat)
		for _, p := range []int{50, 95, 99} {
			result[fmt.Sprintf("p%d_ms", p)] = float64(lat[(len(lat)*p-1)/100]) / 1e6
		}
	}
	j, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("MEASURE %s\n", j)
}

func TestHybridTransferVerification(t *testing.T) {
	block := func(id, seq uint64) []byte {
		b := make([]byte, 256)
		binary.LittleEndian.PutUint64(b, id<<40|seq)
		return b
	}
	a, b, end := block(12, 1), block(12, 2), block(12, 0)
	wrong := bytes.Clone(b)
	wrong[len(wrong)-1] = 1
	for i, blocks := range [][][]byte{{a, b, end}, {a, b}, {a, b, end[:17]}, {a, a, end}, {a, wrong, end}, {a, block(13, 2), end}} {
		r := verifyTransfer(bytes.NewReader(bytes.Join(blocks, nil)), make([]byte, 256), a[8:], 12)
		if (i == 0) != (r.err == nil) || i == 0 && r.blocks != 2 {
			t.Fatal(i, r)
		}
	}
}

func TestHybridTransferPipe(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	r := hybridWorker{lat: make([]time.Duration, 8)}
	r.transfer(a, b, make([]byte, 65536), make([]byte, 65536), 10, time.Now().Add(5*time.Millisecond))
	if r.err != nil || r.ops <= 0 || r.bytes != r.ops*65536 {
		t.Fatal(r.ops, r.bytes, r.err)
	}
}
