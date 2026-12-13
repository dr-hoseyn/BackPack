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
	open, accept func() (net.Conn, error)
	carrier      *net.TCPConn
	close        func()
}

func makeHybridPair(t *testing.T, mode string) hybridPair {
	if mode == "mptcpmux" {
		a, b, raw := comparisonPairWithSocket(t, mode, pathListener)
		return hybridPair{func() (net.Conn, error) { return a.OpenStream() }, func() (net.Conn, error) { return b.AcceptStream() }, raw, func() { a.Close(); b.Close() }}
	}
	multi := mode != "wssmux"
	l, addr := pathListener(t, multi)
	if multi {
		var err error
		l, err = RequireMPTCP(l)
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { l.Close() })
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		return TcpDialerVia(ctx, &Outbound{MPTCP: multi, MPTCPRequired: multi}, addr, 10*time.Second, 30*time.Second, true, 1, 0, 0, 0)
	}
	if mode == "mptcp" {
		return hybridPair{open: func() (net.Conn, error) { return dial(t.Context(), "", "") }, accept: l.Accept, close: func() { l.Close() }}
	}
	var raw *net.TCPConn
	if mode == "hybrid" {
		l = HybridRecordListener{l}
	}
	server, client, _ := announcementPairWithDial(t, true, true, l, addr, func(ctx context.Context, n, a string) (net.Conn, error) {
		c, e := dial(ctx, n, a)
		if e == nil {
			raw = c.(*net.TCPConn)
			if mode == "hybrid" {
				c = &hybridRecordConn{Conn: c}
			}
		}
		return c, e
	})
	cfg := WSMuxSessionConfig(2, MuxSettings{MaxFrameSize: hybridFrameSize(t), MaxReceiveBuffer: 32 << 20, MaxStreamBuffer: 1 << 20}, true)
	wire := WSMuxAnnouncementStream(server)
	if mode == "hybrid" {
		EnableHybridBatching(cfg, wire)
	}
	a, err := NewWatchedWSMuxSession(wire, server.NetConn(), cfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewWatchedWSMuxSession(WSMuxStream(client), client.NetConn(), cfg, smux.Server, nil)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	return hybridPair{func() (net.Conn, error) { return a.OpenStream() }, func() (net.Conn, error) { return b.AcceptStream() }, raw, func() { a.Close(); b.Close(); l.Close() }}
}

func hybridPaths(c *net.TCPConn) ([]mptcpmux.Path, error) {
	for end := time.Now().Add(5 * time.Second); ; {
		paths, err := mptcpmux.Inspect(c)
		if err != nil || len(paths) >= 2 {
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
				case "RetransSegs", "TCPOFOQueue", "TCPRcvCoalesce", "OFOQueue", "TCPTimeouts", "MPJoinAckRx", "MPJoinSynRx", "MPFallbackTokenInit", "MPCapableFallbackSYNACK", "MPCapableFallbackACK":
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
	lat        []time.Duration
	err        error
	raw        *net.TCPConn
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

func TestHybridSample(t *testing.T) {
	mode, scenario := os.Getenv("HY_MODE"), os.Getenv("HY_CASE")
	if mode == "" {
		t.Skip("run tools/hybrid/run.sh")
	}
	n, _ := strconv.Atoi(os.Getenv("HY_N"))
	size, _ := strconv.Atoi(os.Getenv("HY_SIZE"))
	duration, err := time.ParseDuration(os.Getenv("HY_TIME"))
	if err != nil || duration < time.Second || duration > 8*time.Minute || n < 1 || n > 25000 || size < 8 || size > 65536 || !slices.Contains([]string{"wssmux", "mptcp", "hybrid", "mptcpmux", "hybrid-old"}, mode) {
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
		if err != nil || count < 1 || count > 16 {
			t.Fatal("invalid carrier count")
		}
		count = min(n, count)
	}
	pool := make([]hybridPair, count)
	var echo sync.WaitGroup
	t.Cleanup(echo.Wait)
	for i := range pool {
		pair := makeHybridPair(t, mode)
		pool[i] = pair
		t.Cleanup(pair.close)
	}
	for _, pair := range pool {
		echo.Go(func() {
			for {
				c, e := pair.accept()
				if e != nil {
					return
				}
				echo.Go(func() { hybridEcho(c, size) })
			}
		})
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
			var c net.Conn
			defer func() {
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
				r.longest = max(r.longest, latency)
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
	result["frame_limit"] = hybridFrameSize(t)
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
	runtime.ReadMemStats(&after)
	for k, base := range map[string]int64{"syscr": reads, "syscw": writes} {
		if count := procValue("/proc/self/io", k); base >= 0 && count >= base {
			result[k+"_s"] = float64(count-base) / seconds
		}
	}
	result["elapsed_s"] = seconds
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
		ops += r.ops
		bytes += r.bytes
		lat = append(lat, r.lat[:min(int(r.ops), len(r.lat))]...)
	}
	result["errors"] = errors
	result["ops"] = ops
	result["Mbps"] = float64(bytes) * 8e-6 / seconds
	if ops > 0 {
		result["max_ms"] = float64(longest) / 1e6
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
