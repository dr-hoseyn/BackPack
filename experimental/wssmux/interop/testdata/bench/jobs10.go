// Isolated test driver, built in a temporary directory with the archived fixtures.
package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

var stepArm bool
var arm13, mode13 string
var purge13 bool

func init() {
	for _, name := range strings.Fields("xclean xfair xpulse xdiag xheap xmem xcycle xstorm xopen xtrace xsignal xgo xold xstep xfold xpurge ytrace yclean ywork yfair yfour yburst ymix ysolo yheap ystorm yopen ycut yload") {
		for _, rev := range []bool{false, true} {
			key := name
			if rev {
				key += "r"
			}
			commands[key] = func() { stage13(name, rev) }
		}
	}
}
func select13(name string) string {
	oldArm = name == "S10"
	stepArm = name == "Step"
	arm13 = name
	fmt.Println("ARM13", name, time.Now().UTC().Format(time.RFC3339Nano))
	if name == "Go" {
		return "Go"
	}
	return "Rust"
}
func end13() { fmt.Println("END13", time.Now().UTC().Format(time.RFC3339Nano)) }
func stage13(name string, rev bool) {
	mode13 = name
	arms := []string{"Go", "S10", "Step", "Fold"}
	if strings.HasPrefix(name, "y") {
		arms = append(arms, "Solo")
	}
	if name == "ytrace" {
		arms = arms[:4]
	}
	if name == "xsignal" {
		arms = []string{"Step", "Fold"}
	}
	if name == "xtrace" {
		arms = []string{"S10", "Step", "Fold"}
	}
	if rev {
		for i, j := 0, len(arms)-1; i < j; i, j = i+1, j-1 {
			arms[i], arms[j] = arms[j], arms[i]
		}
	}
	prof := name == "ytrace" || name == "xdiag" || name == "xsignal" || name == "xtrace"
	run := func(kind string, n, sec, k int) {
		for _, arm := range arms {
			peer := select13(arm)
			measure(spec{kind, peer, "wss", arm, n, sec, 2, k, 0, prof})
			end13()
		}
	}
	switch name {
	case "ytrace":
		run("busy", 256, 3, 1)
		run("busy", 1024, 5, 1)
		run("busy", 1024, 3, 4)
		run("small", 64, 3, 1)
	case "yload":
		run("bulk", 4, 4, 1)
		run("busy", 1024, 4, 1)
		run("equal", 1024, 3, 1)
	case "yclean":
		for _, n := range []int{1, 4, 64} {
			run("bulk", n, 5, 1)
		}
	case "yfair":
		run("equal", 1024, 3, 1)
		run("busy", 256, 3, 1)
		run("small", 64, 3, 1)
		run("burst", 256, 3, 1)
	case "ymix":
		run("busy", 1024, 10, 1)
		run("busy", 1024, 3, 4)
	case "yfour":
		run("bulk", 4, 10, 1)
	case "ywork":
		run("bulk", 4, 0, 1)
		run("busy", 1024, 0, 1)
		run("burst", 256, 0, 1)
		run("small", 64, 0, 1)
	case "ysolo":
		resident(select13("Solo"), 25000, 4, 1, false)
		end13()
	case "yheap":
		for _, a := range arms {
			resident(select13(a), 2048, 4, 3, true)
			end13()
		}
	case "ystorm", "yopen", "ycut":
		width := 128
		if name == "yopen" {
			width = 5000
		}
		for _, a := range arms {
			replace13(select13(a), width)
			end13()
		}
	case "xclean":
		for _, n := range []int{1, 4, 64} {
			run("bulk", n, 5, 1)
		}
		run("mix", 10, 3, 1)
	case "xfair":
		run("equal", 256, 3, 1)
		run("equal", 1024, 3, 1)
		run("busy", 1024, 3, 1)
		run("busy", 1024, 3, 4)
		run("burst", 256, 3, 1)
	case "xpulse":
		run("thin", 64, 3, 1)
		run("train", 256, 3, 1)
		run("wide13", 512, 3, 4)
	case "xdiag":
		run("bulk", 4, 4, 1)
		run("equal", 1024, 3, 1)
		run("busy", 1024, 3, 1)
		run("burst", 256, 3, 1)
	case "xsignal":
		run("bulk", 4, 5, 1)
		run("burst", 256, 3, 1)
	case "xtrace":
		run("equal", 256, 4, 1)
		run("burst", 256, 3, 1)
		run("bulk", 4, 3, 1)
	case "xgo", "xold", "xstep", "xfold":
		label := map[string]string{"xgo": "Go", "xold": "S10", "xstep": "Step", "xfold": "Fold"}[name]
		resident(select13(label), 25000, 4, 1, false)
		end13()
	case "xmem", "xheap", "xpurge", "xcycle":
		for _, a := range arms {
			purge13 = name == "xpurge"
			if purge13 && a == "Go" {
				continue
			}
			if name == "xcycle" {
				resident(select13(a), 1024, 1, 6, false)
			} else {
				resident(select13(a), 2048, 4, 3, name != "xmem")
			}
			end13()
		}
	case "xstorm", "xopen":
		width := 128
		if name == "xopen" {
			width = 5000
		}
		for _, a := range arms {
			replace13(select13(a), width)
			end13()
		}
	}
}
func burst13(kind string) (int, int64) {
	switch kind {
	case "thin":
		return 1, 50000000
	case "train":
		return 8, 20000000
	case "wide13":
		return 16, 40000000
	case "burst":
		return 4, 10000000
	}
	return 0, 0
}
func pace13(kind string, count int, begin time.Time) {
	n, period := burst13(kind)
	if n > 0 && count%n == 0 {
		now := time.Since(begin).Nanoseconds()
		time.Sleep(time.Duration(period - now%period))
	}
}
func system13(f *fixture) map[string]any {
	vm := map[string]int64{}
	for _, t := range []*child{f.server, f.client} {
		for _, line := range strings.Split(read10(fmt.Sprintf("/proc/%d/status", t.cmd.Process.Pid)), "\n") {
			p := strings.Fields(line)
			if len(p) < 2 {
				continue
			}
			switch p[0] {
			case "VmSize:", "VmPeak:", "VmData:", "VmSwap:", "RssAnon:", "RssFile:":
				x, err := strconv.ParseInt(p[1], 10, 64)
				check(err)
				vm[p[0]] += x
			}
		}
	}
	return map[string]any{"VM": vm, "Proc": current(f), "Ticks": [][]int64{tick(f.server), tick(f.client)}}
}
func observe13(f *fixture, tag string, cycle int, at time.Time) {
	t := system13(f)
	t["Tag"] = tag
	t["Cycle"] = cycle
	t["Time"] = time.Since(at).Nanoseconds()
	t["S"] = f.server.status()
	t["C"] = f.client.status()
	t["Backend"] = f.active.Load()
	t["IO"] = proc(f)
	t["OS"] = machine()
	if f.conf.profile && f.server.rust {
		t["Server"] = links(f.server)
		t["Client"] = links(f.client)
	}
	result("POINT13", t)
}
func monitor13(f *fixture, at time.Time, seq int) {
	t := system13(f)
	t["Seq"] = seq
	t["Ns"] = time.Since(at).Nanoseconds()
	t["S"] = f.server.status()
	t["C"] = f.client.status()
	t["IO"] = proc(f)
	t["OS"] = machine()
	if mode13 == "ytrace" {
		t["Sched"] = sched14(f)
	}
	if f.server.rust && mode13 == "ytrace" {
		t["Server"] = links(f.server)
		t["Client"] = links(f.client)
	}
	t["End"] = time.Since(at).Nanoseconds()
	result("SAMPLE13", t)
}
func open13(f *fixture, peer string, n, k int, profile bool) {
	if mode13 == "yheap" && peer == "Rust" {
		f.env = append(f.env, "MIMALLOC_SHOW_STATS=1")
	}
	if purge13 {
		f.env = append(f.env, "MIMALLOC_PURGE_DELAY=0", "MIMALLOC_PURGE_DECOMMITS=1", "MIMALLOC_SHOW_STATS=1")
	}
	f.start(peer, peer)
	if peer == "Rust" {
		poolReady(f)
	}
	time.Sleep(180 * time.Millisecond)
	result("SET13", map[string]any{"Arm": arm13, "Peer": peer, "N": n, "Pool": k, "Profile": profile, "Purge": purge13})
}
func resident(peer string, n, k, cycles int, profile bool) {
	holding = n > 10000
	budget = 155 * time.Second
	f := setup(spec{"resident", peer, "wss", arm13, n, 0, 2, k, 0, profile})
	defer f.dispose()
	open13(f, peer, n, k, profile)
	at := time.Now()
	observe13(f, "start", 0, at)
	for c := 1; c <= cycles; c++ {
		t := time.Now()
		cs := open10(f, n)
		opened := time.Since(t)
		observe13(f, "connected", c, at)
		seconds := 1
		if n > 10000 {
			seconds = 4
		}
		if mode13 != "xcycle" {
			g := make([][]int, k)
			for i := range cs {
				g[i%k] = append(g[i%k], i)
			}
			popPhase(f, "mixed", g, cs, seconds)
			observe13(f, "traffic", c, at)
		}
		chunks(n, 64, func(i int) { exchange(cs[i], []byte{byte(i), byte(i >> 8), 42}, make([]byte, 3)) })
		t = time.Now()
		close10(f, cs)
		drained := time.Since(t)
		result("CYCLE13", map[string]any{"Cycle": c, "N": n, "Open": opened.Nanoseconds(), "Drain": drained.Nanoseconds()})
		observe13(f, "drain", c, at)
		if mode13 == "xcycle" {
			time.Sleep(time.Second / 4)
		} else {
			time.Sleep(time.Second)
		}
		observe13(f, "idle", c, at)
	}
	for _, pause := range []time.Duration{time.Second * 2, time.Second * 4} {
		if mode13 == "xcycle" {
			break
		}
		time.Sleep(pause)
		observe13(f, fmt.Sprint("idle", pause), cycles, at)
	}
	f.done()
}

// Verify retirement and restoration of the entire user set. The healthy
// background probes stop before the deliberate whole-client fault.
func replace13(peer string, width int) {
	const n = 5000
	holding = false
	budget = 95 * time.Second
	f := setup(spec{"restore", peer, "wss", arm13, n, 0, 2, 4, 0, false})
	defer f.dispose()
	open13(f, peer, n, 4, false)
	origin = time.Now()
	admissions.Clear()
	assignments.Clear()
	observe13(f, "start", 0, origin)
	cs := open10(f, n)
	observe13(f, "before", 0, origin)
	cut := time.Since(origin).Nanoseconds()
	f.client.cut()
	f.client = f.launch(peer, "client")
	f.ready()
	ready := time.Since(origin).Nanoseconds()
	ids := make([]int, n)
	chunks(n, 128, func(i int) {
		ids[i] = i
		c := cs[i]
		check(c.SetReadDeadline(time.Now().Add(8 * time.Second)))
		size, err := c.Read(make([]byte, 1))
		if e, ok := err.(net.Error); ok {
			need(!e.Timeout(), "stale timeout")
		}
		need(err != nil && size == 0, "stale reply")
		c.Close()
	})
	retired := time.Since(origin).Nanoseconds()
	end := monitor10(f)
	var rows []restored10
	if mode13 == "ycut" {
		rows = restore14(f, cs, ids, width)
	} else {
		rows = restore10(f, cs, ids, width)
	}
	end()
	failures := 0
	for _, row := range rows {
		if row.Err != "" {
			failures++
		}
	}
	result("RESTORE13", map[string]any{"Width": width, "Cut": cut, "Ready": ready, "Retired": retired, "Rows": rows, "Errors": failures})
	need(failures == 0, "missing user echoes")
	need(f.active.Load() == n, "all restored users")
	observe13(f, "restored", 0, origin)
	chunks(n, 64, func(i int) { exchange(cs[i], []byte{byte(i), byte(i >> 8), 79}, make([]byte, 3)) })
	probe := time.Since(origin).Nanoseconds()
	t := time.Now()
	close10(f, cs)
	result("CLEAN13", map[string]any{"Drain": time.Since(t).Nanoseconds(), "Probe": probe})
	time.Sleep(550 * time.Millisecond)
	observe13(f, "drain", 0, origin)
	f.done()
}

type windows13 struct {
	prev time.Time
	gap  map[int64]int
	data [][4]int64
}

func (w *windows13) init(sec int) { w.gap = map[int64]int{}; w.data = make([][4]int64, 20*sec+1000) }
func (w *windows13) store(begin, start, stop time.Time, d int64, size int) {
	if !w.prev.IsZero() {
		w.gap[start.Sub(w.prev).Microseconds()]++
	}
	w.prev = start
	i := int(stop.Sub(begin) / (50 * time.Millisecond))
	need(i < len(w.data), "completion overflow")
	q := &w.data[i]
	q[0] += int64(size) * 2
	q[1]++
	q[2] = max(q[2], d)
	q[3] += d
}
func emit13(rows []windows13, sec int) {
	var r windows13
	r.init(max(sec, 15))
	last := 20 * sec
	for _, w := range rows {
		for k, n := range w.gap {
			r.gap[k] += n
		}
		for i, q := range w.data {
			if q[1] == 0 {
				continue
			}
			t := &r.data[i]
			t[0] += q[0]
			t[1] += q[1]
			t[2] = max(t[2], q[2])
			t[3] += q[3]
			last = max(last, i+1)
		}
	}
	result("WINDOW13", map[string]any{"Gap": r.gap, "Bins": r.data[:last]})
}

// Per-stream targets keep the payload and count identical across implementations.
func quota14(j spec, i int) int {
	switch j.Name {
	case "bulk":
		return 512
	case "small":
		return 2000
	case "burst":
		return 128
	case "busy":
		if i < 4 {
			return 48
		}
		if i%5 == 4 {
			return 9
		}
		return 36
	}
	panic("missing quota")
}
func sched14(f *fixture) map[string]any {
	s := map[string]any{}
	read := func(p string) string { b, _ := os.ReadFile(p); return strings.TrimSpace(string(b)) }
	for k, p := range map[string]int{"C": f.client.cmd.Process.Pid, "S": f.server.cmd.Process.Pid, "D": os.Getpid()} {
		root := fmt.Sprintf("/proc/%d/task/", p)
		tasks, _ := os.ReadDir(root)
		z := [5]int64{}
		for _, e := range tasks {
			dir := root + e.Name() + "/"
			for j, w := range strings.Fields(read(dir + "schedstat")) {
				if j < 3 {
					a, _ := strconv.ParseInt(w, 10, 64)
					z[j] += a
				}
			}
			for _, line := range strings.Split(read(dir+"sched"), "\n") {
				h := strings.Fields(line)
				if len(h) != 3 {
					continue
				}
				n, _ := strconv.ParseInt(h[2], 10, 64)
				if strings.HasSuffix(h[0], "nr_migrations") {
					z[3] += n
				}
				if h[0] == "nr_switches" {
					z[4] += n
				}
			}
		}
		s[k] = z
	}
	for _, line := range strings.Split(read("/proc/stat"), "\n") {
		h := strings.Fields(line)
		if len(h) < 2 {
			continue
		}
		switch h[0] {
		case "ctxt", "intr", "softirq", "procs_running", "procs_blocked":
			s[h[0]] = h[1]
		}
	}
	for _, k := range []string{"io", "cpu", "memory"} {
		s[k] = read("/proc/pressure/" + k)
	}
	s["source"] = read("/sys/devices/system/clocksource/clocksource0/current_clocksource")
	s["utc"] = time.Now().UTC().Format(time.RFC3339Nano)
	return s
}

// First 64 restored users verify identical mixed payloads during the remaining admissions.
func restore14(f *fixture, cs []net.Conn, ids []int, width int) []restored10 {
	first := restore10(f, cs, ids[:64], width)
	for _, z := range first {
		need(z.Err == "", "early echo")
	}
	rest := make(chan []restored10, 1)
	go func() { rest <- restore10(f, cs, ids[64:], width) }()
	metrics := make([][][2]int64, 64)
	probe := func(i int) {
		size := 64
		if i < 32 {
			size = 32768
		}
		p := make([]byte, size)
		q := make([]byte, size)
		p[0] = byte(i)
		for n := range 32 {
			p[1] = byte(n)
			a := time.Since(origin).Nanoseconds()
			exchange(cs[i], p, q)
			metrics[i] = append(metrics[i], [2]int64{a, time.Since(origin).Nanoseconds()})
		}
	}
	parallel(64, probe)
	out := append(first, (<-rest)...)
	result("DURING14", metrics)
	return out
}
