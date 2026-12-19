// Linux-only supplementary tests. Compiled with the Stage 7 process fixture.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

type spec struct {
	Name, Peer, Mode, Policy      string
	N, Sec, Workers, Pool, Buffer int
	Profile                       bool
}
type worker struct {
	Size, Count, Late int
	Max, First, Last  int64
}
type ioStats struct{ Reads, Writes, Voluntary, Forced, RunWait, Switches, Sockets int64 }

func proc(f *fixture) (s ioStats) {
	for _, c := range []*child{f.server, f.client} {
		root := fmt.Sprintf("/proc/%d", c.cmd.Process.Pid)
		dirs, _ := os.ReadDir(root + "/task")
		for _, d := range dirs {
			prefix := root + "/task/" + d.Name()
			b, _ := os.ReadFile(prefix + "/schedstat")
			var cpu, wait, n int64
			fmt.Sscan(string(b), &cpu, &wait, &n)
			s.RunWait += wait
			s.Switches += n
			b, _ = os.ReadFile(prefix + "/status")
			for _, line := range strings.Split(string(b), "\n") {
				var label string
				var value int64
				fmt.Sscan(line, &label, &value)
				switch label {
				case "voluntary_ctxt_switches:":
					s.Voluntary += value
				case "nonvoluntary_ctxt_switches:":
					s.Forced += value
				}
			}
		}
		b, _ := os.ReadFile(root + "/io")
		for _, line := range strings.Split(string(b), "\n") {
			var k string
			var v int64
			fmt.Sscan(line, &k, &v)
			if k == "syscr:" {
				s.Reads += v
			}
			if k == "syscw:" {
				s.Writes += v
			}
		}
		fs, _ := os.ReadDir(root + "/fd")
		for _, x := range fs {
			dst, _ := os.Readlink(filepath.Join(root, "fd", x.Name()))
			if strings.HasPrefix(dst, "socket:") {
				s.Sockets++
			}
		}
	}
	return
}
func result(tag string, r any) { v, err := json.Marshal(r); check(err); fmt.Println(tag, string(v)) }

type trial struct {
	Job                           spec
	Ns, Wall, Bytes, User, Kernel int64
	Workers                       []worker
	Hist, Interactive             map[int64]int
	Warm, Peak, Drain             sample
	Before, After, Closed         ioStats
	Begin, Mid, End, Final        []int64
	Backend                       int64
	Series                        []sample
}

func setup(j spec) *fixture {
	cfg := defaults()
	cfg.pool = j.Pool
	cfg.profile = j.Profile
	cfg.limit = max(j.N+256, 4096)
	cfg.per = cfg.limit
	if j.Mode == "ws" {
		cfg.mode = "ws"
	}
	f := create(cfg)
	f.env = append(f.env, fmt.Sprint("W7_WORKERS=", j.Workers), fmt.Sprint("GOMAXPROCS=", j.Workers), "W7_POLICY="+j.Policy, fmt.Sprint("W7_BUFFER=", j.Buffer))
	if j.Profile {
		f.env = append(f.env, "S8_SAMPLING=1")
	}
	if j.Mode == "raw" {
		f.env = append(f.env, "W7_RAW=1")
	}
	return f
}
func sizes(j spec, i int) (int, bool) {
	switch j.Name {
	case "small":
		return 64, true
	case "thin":
		return 1024, true
	case "train":
		return 32768, false
	case "wide13":
		if i%4 == 3 {
			return 64, true
		}
		return 65536, false
	case "bulk":
		return 131072, false
	case "equal":
		return 4096, false
	case "one3":
		if i == 0 {
			return 131072, false
		}
	case "mix":
		if i < 2 {
			return 131072, false
		}
	case "varied":
		return []int{64, 512, 8192, 65536}[i%4], i%4 == 0
	case "slow":
		if i < 2 {
			return 65536, false
		}
	case "busy":
		switch {
		case i == 0:
			return 131072, false
		case i <= 3:
			return 64, true
		case i%5 == 0:
			return 65536, false
		case i%5 == 1:
			return 512, false
		case i%5 == 2:
			return 4096, false
		case i%5 == 3:
			return 256, false
		default:
			return 32, false
		}
	case "burst":
		return []int{256, 4096, 32768, 64}[i%4], i%4 == 3
	}
	return 64, true
}
func measure(j spec) {
	result("START", j)
	f := setup(j)
	defer f.dispose()
	created := time.Now()
	acc15 = make([]request15, j.N)
	stamp15 = time.Now()
	if family15 == "a" || family15 == "d" || j.Profile {
		launch15(f, j)
	} else {
		f.start(j.Peer, j.Peer)
	}
	{
		if j.Peer == "Rust" && j.Pool > 1 {
			poolReady(f)
		}
		time.Sleep(300 * time.Millisecond)
		port := strings.Split(f.hub, ":")[1]
		val, _ := strconv.Atoi(port)
		table, err := os.ReadFile("/proc/net/tcp")
		check(err)
		admitted := 0
		for _, line := range strings.Split(string(table), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 3 && fields[1] == fmt.Sprintf("0100007F:%04X", val) && fields[3] == "01" {
				admitted++
			}
		}
		result("TCP17", map[string]int{"Requested": j.Pool, "Established": admitted})
		result("POOL17", [][]int64{f.client.status(), f.server.status()})
	}
	n := j.N
	t := trial{Job: j, Workers: make([]worker, n), Hist: map[int64]int{}, Interactive: map[int64]int{}}
	cs := make([]net.Conn, n)
	for k := 0; k < n; k += 48 {
		parallel(min(48, n-k), func(i int) {
			id := i + k
			acc15[id].Dial = time.Since(stamp15).Nanoseconds()
			c := dial(f.local)
			acc15[id].Echo = time.Since(stamp15).Nanoseconds()
			exchange(c, []byte{byte(i)}, make([]byte, 1))
			acc15[id].End = time.Since(stamp15).Nanoseconds()
			cs[id] = c
		})
	}
	need(f.active.Load() == int64(n), "warm sockets")
	time.Sleep(100 * time.Millisecond)
	stage := make([]slices15, n)
	h := make([]map[int64]int, n)
	var ready, syncAll sync.WaitGroup
	ready.Add(n)
	extra := make([]windows13, n)
	syncAll.Add(n)
	start := make(chan struct{})
	done := make(chan time.Duration)
	var begin time.Time
	for i := range n {
		go func() {
			defer syncAll.Done()
			size, _ := sizes(j, i)
			payload := bytes.Repeat([]byte{byte(1 + i%251)}, size)
			payload[0] = byte(i >> 8)
			payload[1] = byte(i)
			dst := make([]byte, size)
			hist := make(map[int64]int)
			w := worker{Size: size}
			extra[i].init(max(15, j.Sec))
			c := cs[i]
			ready.Done()
			<-start
			stop := time.Duration(j.Sec) * time.Second
			if j.Name == "varied" && i%4 == 2 {
				stop = stop * 3 / 4
			}
			goal := 0
			if mode13 == "ymeter" {
				if j.Name == "bulk" {
					goal = 1680
				} else {
					goal = quota14(j, i)
				}
			}
			for (goal == 0 && time.Since(begin) < stop) || w.Count < goal {
				stamp := time.Now()
				if (j.Name == "slow" && i == 0) || (j.Name == "busy" && i == 5) {
					_, err := c.Write(payload)
					check(err)
					time.Sleep(10 * time.Millisecond)
					_, err = io.ReadFull(c, dst)
					check(err)
					need(bytes.Equal(payload, dst), "slow body")
				} else {
					exchange(c, payload, dst)
				}
				now := time.Now()
				ns := now.Sub(stamp).Nanoseconds()
				hist[ns/1000]++
				extra[i].store(begin, stamp, now, ns, size)
				stage[i].add(stamp.Sub(begin).Nanoseconds(), ns, size)
				if w.Count == 0 {
					acc15[i].FirstStart = stamp.Sub(begin).Nanoseconds()
					acc15[i].FirstStop = now.Sub(begin).Nanoseconds()
				}
				w.Count++
				w.Max = max(w.Max, ns)
				if ns > 250000000 {
					w.Late++
				}
				if w.Count == 1 {
					w.First = now.Sub(begin).Nanoseconds()
				}
				w.Last = now.Sub(begin).Nanoseconds()
				if j.Name == "varied" && i%4 == 1 {
					time.Sleep(time.Millisecond)
				}
				if j.Name == "busy" && i > 3 {
					switch i % 5 {
					case 1:
						time.Sleep(time.Millisecond)
					case 2:
						if w.Count%4 == 0 {
							time.Sleep(8 * time.Millisecond)
						}
					case 4:
						time.Sleep(100 * time.Millisecond)
					}
				}
				if mode13 == "ymeter" {
					time.Sleep(time.Until(begin.Add(time.Duration(w.Count) * time.Duration(j.Sec) * time.Second / time.Duration(goal))))
				} else {
					pace13(j.Name, w.Count, begin)
				}
			}
			t.Workers[i] = w
			h[i] = hist
		}()
	}
	ready.Wait()
	t.Warm = current(f)
	snapshot15(f, "pre", stamp15)
	t.Peak = t.Warm
	if j.Profile {
		t.Begin = f.stats("start")
		t.Before = proc(f)
	}
	result("MACHINE", machine())
	begin = time.Now()
	close(start)
	go func() { syncAll.Wait(); done <- time.Since(begin) }()
	ticker := time.NewTicker(100 * time.Millisecond)
	tick := 0
loop:
	for {
		select {
		case elapsed := <-done:
			t.Ns = elapsed.Nanoseconds()
			break loop
		case <-ticker.C:
			tick++
			if tick == 5 || tick == 20 {
				snapshot15(f, fmt.Sprint(tick), begin)
			}
			m := current(f)
			t.Peak.merge(m)
			if tick%10 == 0 {
				t.Series = append(t.Series, m)
			}
			if mode13 == "ytrace" {
				monitor13(f, begin, tick)
			}
			if j.Profile && tick == 4 && j.Peer == "Rust" {
				result("DETAIL13", map[string]any{"S": links(f.server), "C": links(f.client)})
			}
			if j.Profile && tick == 4 {
				t.Mid = f.stats("mid")
				t.Backend = f.active.Load()
			}
		}
	}
	ticker.Stop()
	result("MACHINE", machine())
	if j.Profile {
		t.After = proc(f)
		t.End = f.stats("end")
	}
	snapshot15(f, "after", begin)
	for i, x := range t.Workers {
		need(x.Count > 0, "starvation")
		t.Bytes += int64(x.Size) * 2 * int64(x.Count)
		_, interactive := sizes(j, i)
		for k, v := range h[i] {
			t.Hist[k] += v
			if interactive {
				t.Interactive[k] += v
			}
		}
	}
	if family15 == "a" || family15 == "d" {
		resume15(f, cs, j)
	}
	if family15 == "q" {
		tls15(f)
	}
	t0 := time.Now()
	parallel(n, func(i int) { fin(cs[i]) })
	f.drain()
	fmt.Println("DRAIN13", time.Since(t0).Nanoseconds())
	time.Sleep(150 * time.Millisecond)
	t.Drain = current(f)
	t.Final = f.stats("drain")
	need(f.active.Load() == 0, "backend leak")
	if j.Profile {
		t.Closed = proc(f)
	}
	f.done()
	for _, c := range []*child{f.server, f.client} {
		t.User += c.cmd.ProcessState.UserTime().Nanoseconds()
		t.Kernel += c.cmd.ProcessState.SystemTime().Nanoseconds()
	}
	t.Wall = time.Since(created).Nanoseconds()
	result("SCORE", t)
	emit13(extra, j.Sec)
	result("PHASE15", merge15(stage))
	result("FIRST15", acc15)
}
func plan(mode string) []spec {
	var jobs []spec
	add := func(kind string, n, sec int, prof bool, layer string, pool, workers int, pol string, buf int, peers ...string) {
		for _, peer := range peers {
			jobs = append(jobs, spec{kind, peer, layer, pol, n, sec, workers, pool, buf, prof})
		}
	}
	both := []string{"Go", "Rust"}
	rev := []string{"Rust", "Go"}
	switch mode {
	case "base", "scale", "diag", "before", "after":
		profile := mode == "diag" || mode == "before" || mode == "after"
		for _, kind := range []string{"bulk", "equal"} {
			for _, n := range []int{1, 2, 4, 8, 16, 32, 64, 256, 1024, 2048} {
				if kind == "bulk" && n > 64 {
					continue
				}
				sec := 5
				if profile {
					sec = 2
				}
				if mode == "scale" || mode == "after" {
					add(kind, n, sec, profile, "wss", 1, 2, "default", 0, rev...)
				} else {
					add(kind, n, sec, profile, "wss", 1, 2, "default", 0, both...)
				}
			}
		}
	case "isolate", "iso2":
		for _, test := range []struct {
			mode    string
			pool, w int
		}{{"ws", 1, 2}, {"raw", 1, 2}, {"wss", 1, 2}, {"wss", 2, 2}, {"wss", 4, 2}, {"wss", 1, 1}, {"wss", 1, 4}} {
			for _, kind := range []string{"bulk", "mix"} {
				n := 4
				if kind == "mix" {
					n = 10
				}
				peers := both
				if mode == "iso2" {
					peers = rev
				}
				if test.mode == "raw" {
					peers = []string{"Rust"}
				}
				add(kind, n, 6, false, test.mode, test.pool, test.w, "default", 0, peers...)
			}
		}
	default:
		jobs = extra(mode)
	}
	return jobs
}
func run8(group string) {
	mode := strings.TrimPrefix(group, "s8")
	if mode == "churn" {
		for _, name := range []string{"Rust", "Go"} {
			bench(name, "churn", 8, 20, false)
		}
		return
	}
	if mode == "reconnect" {
		reconnect8()
		return
	}
	if mode == "list" {
		result("PLAN", plan(os.Args[2]))
		return
	}
	if strings.HasPrefix(mode, "load") {
		suffix := strings.TrimPrefix(mode, "load")
		peers := []string{"Go", "Rust"}
		if strings.HasPrefix(suffix, "rust") {
			suffix = strings.TrimPrefix(suffix, "rust")
			peers = peers[1:]
		}
		n, err := strconv.Atoi(suffix)
		check(err)
		need(n >= 32 && n <= 25000, "load bound")
		load8(n, peers)
		return
	}
	jobs := plan(mode)
	need(len(jobs) > 0, "no job")
	for _, j := range jobs {
		measure(j)
	}
}
func extra(mode string) []spec {
	var a []spec
	add := func(kind string, n, sec int, prof bool, pol string, buf int, peer string) {
		a = append(a, spec{kind, peer, "wss", pol, n, sec, 2, 1, buf, prof})
	}
	switch mode {
	case "tls", "tls2", "tlsprof":
		for _, n := range []int{4, 10, 64} {
			kind := "bulk"
			if n == 10 {
				kind = "mix"
			}
			pol := []string{"rr", "tls64", "tls128"}
			if n == 64 {
				pol = []string{"rr", "extra", "wide"}
			}
			for k := range 3 {
				idx := k
				if mode == "tls2" {
					idx = 2 - k
				}
				sec := 7
				if mode == "tlsprof" {
					sec = 2
				}
				add(kind, n, sec, mode == "tlsprof", pol[idx], 131072, "Rust")
			}
		}
	case "owner", "owner2":
		for _, n := range []int{1, 4, 10, 64} {
			kind := "bulk"
			if n == 10 {
				kind = "mix"
			}
			for k := range 2 {
				idx := k
				if mode == "owner2" {
					idx = 1 - k
				}
				add(kind, n, 7, false, []string{"rr", "joined"}[idx], 16384, "Rust")
			}
		}
	case "tiers", "tiers2":
		for _, n := range []int{4, 32, 64, 10} {
			name := "bulk"
			if n == 10 {
				name = "mix"
			}
			for k := range 3 {
				idx := k
				if mode == "tiers2" {
					idx = 2 - k
				}
				add(name, n, 6, false, []string{"rr", "tier64", "tier32"}[idx], 16384, "Rust")
			}
		}
	case "buf", "buf2":
		for _, kind := range []string{"bulk", "mix"} {
			n := 4
			if kind == "mix" {
				n = 10
			}
			for k := range 5 {
				i := k
				if mode == "buf2" {
					i = 4 - k
				}
				pol := "rr"
				b := []int{16384, 32768, 65536, 131072, 16384}[i]
				if i == 4 {
					pol = "yield"
				}
				add(kind, n, 7, false, pol, b, "Rust")
			}
		}
	case "sched1", "sched2", "schedp", "test":
		for i, name := range []string{"bulk", "one3", "varied", "slow", "burst"} {
			for k := range 7 {
				idx := k
				if mode == "sched2" {
					idx = 6 - k
				}
				sec := 4
				if mode == "schedp" {
					sec = 2
				}
				if mode == "test" {
					sec = 1
					if idx > 0 {
						continue
					}
				}
				add(name, []int{4, 4, 16, 6, 64}[i], sec, mode == "schedp", []string{"rr", "wrr", "drr", "wfq", "prio", "adaptive", "hybrid"}[idx], 16384, "Rust")
			}
		}
	case "mix8", "mixrev":
		order := []string{"Go", "Rust"}
		if mode == "mixrev" {
			order = []string{"Rust", "Go"}
		}
		for i, name := range []string{"bulk", "one3", "varied", "slow", "burst"} {
			for _, peer := range order {
				add(name, []int{4, 4, 16, 6, 64}[i], 7, false, "default", 0, peer)
			}
		}
	case "sample":
		for _, kind := range []string{"bulk", "mix"} {
			n := 4
			if kind == "mix" {
				n = 10
			}
			for _, b := range []int{16384, 32768, 65536, 131072} {
				add(kind, n, 4, true, "rr", b, "Rust")
			}
		}
	}
	return a
}
func health() int {
	b, err := os.ReadFile("/proc/meminfo")
	check(err)
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "MemAvailable:") {
			v, _ := strconv.Atoi(strings.Fields(line)[1])
			return v
		}
	}
	panic("missing memory")
}
func load8(n int, peers []string) {
	for _, peer := range peers {
		j := spec{"resident", peer, "wss", "default", n, 20, 2, 4, 0, true}
		f := setup(j)
		defer f.dispose()
		f.start(peer, peer)
		// The Go readiness bit only guarantees one admitted carrier.
		time.Sleep(350 * time.Millisecond)
		all := make([]net.Conn, 0, n)
		stop := false
		fmt.Println("LOAD", peer, n, health(), current(f))
		for k := 0; k < n; k += 32 {
			batch := make([]net.Conn, min(32, n-k))
			parallel(len(batch), func(i int) {
				c := dial(f.local)
				exchange(c, []byte{byte(i)}, make([]byte, 1))
				batch[i] = c
			})
			all = append(all, batch...)
			if len(all)%512 == 0 || len(all) == n {
				fmt.Println("RAMP", peer, len(all), health(), current(f))
			}
			if health() < 160*1024 || time.Until(deadline(f)) < 32*time.Second {
				stop = true
				break
			}
		}
		fmt.Println("RESIDENT", peer, len(all), stop, health(), current(f), proc(f))
		need(f.active.Load() == int64(len(all)), "missing active")
		f.stats("resident")
		var volume, ops int64
		waits := map[int64]int{}
		for epoch := range 20 {
			if time.Until(deadline(f)) < 9*time.Second {
				panic("load deadline")
			}
			then := time.Now()
			var mu sync.Mutex
			parallel(32, func(i int) {
				b := bytes.Repeat([]byte{byte(i)}, []int{64, 256, 1024, 32768}[i%4])
				r := make([]byte, len(b))
				c := all[(epoch*32+i)%len(all)]
				for range 24 {
					stamp := time.Now()
					if i == 0 {
						time.Sleep(2 * time.Millisecond)
					}
					exchange(c, b, r)
					mu.Lock()
					volume += 2 * int64(len(b))
					ops++
					waits[time.Since(stamp).Microseconds()]++
					mu.Unlock()
				}
			})
			time.Sleep(time.Second - time.Since(then))
			fmt.Println("HOLD", peer, epoch, health(), current(f))
			if epoch%5 == 4 {
				f.stats("hold")
			}
		}
		result("TIMES", waits)
		fmt.Println("BEFORE_CLOSE", peer, ops, volume, current(f))
		begin := time.Now()
		for k := 0; k < len(all); k += 128 {
			parallel(min(128, len(all)-k), func(i int) {
				if i%3 == 0 {
					all[k+i].Close()
				} else {
					fin(all[k+i])
				}
			})
		}
		f.drain()
		elapsed := time.Since(begin)
		time.Sleep(150 * time.Millisecond)
		fmt.Println("AFTER_CLOSE", peer, elapsed.Nanoseconds(), health(), current(f), proc(f))
		f.stats("drain")
		f.done()
		fmt.Println("EXIT", peer, f.server.cpu+f.client.cpu)
		f.dispose()
		runtime.GC()
		if stop {
			fmt.Println("CAP", peer, len(all))
			return
		}
	}
}
func deadline(f *fixture) time.Time { t, _ := f.ctx.Deadline(); return t }

// Do not replay ambiguous work after an endpoint dies. Every round uses
// independent forwarded users and fresh, checked data.
func reconnect8() {
	for run := 0; run < 2; run++ {
		peers := []string{"Go", "Rust"}
		if run == 1 {
			peers = []string{"Rust", "Go"}
		}
		for _, n := range []int{1, 4} {
			for _, peer := range peers {
				j := spec{"reconnect", peer, "wss", "default", n, 1, 2, 1, 0, false}
				f := setup(j)
				f.start(peer, peer)
				connect := func() []net.Conn {
					flows := make([]net.Conn, n)
					parallel(n, func(i int) {
						c := dial(f.local)
						exchange(c, []byte{byte(i + 1)}, make([]byte, 1))
						flows[i] = c
					})
					return flows
				}
				block := func(flows []net.Conn) int64 {
					start := time.Now()
					parallel(n, func(i int) {
						body := bytes.Repeat([]byte{byte(i + 9)}, 131072)
						dst := make([]byte, len(body))
						for x := 0; x < 32/n; x++ {
							exchange(flows[i], body, dst)
						}
					})
					return time.Since(start).Nanoseconds()
				}
				for episode := 0; episode < 4; episode++ {
					old := connect()
					baseline := []int64{}
					block(old)
					for range 5 {
						baseline = append(baseline, block(old))
					}
					t0 := time.Now()
					f.client.cut()
					parallel(n, func(i int) {
						c := old[i]
						check(c.SetDeadline(time.Now().Add(4 * time.Second)))
						m, err := c.Read(make([]byte, 1))
						need(m == 0 && err != nil, "lost carrier undetected")
						if ne, ok := err.(net.Error); ok && ne.Timeout() {
							panic("old connection not closed")
						}
						c.Close()
					})
					loss := time.Since(t0).Nanoseconds()
					f.client = f.launch(peer, "client")
					f.ready()
					admitted := time.Since(t0).Nanoseconds()
					cs := connect()
					good := time.Since(t0).Nanoseconds()
					sample := []int64{}
					ends := []int64{}
					for range 8 {
						sample = append(sample, block(cs))
						ends = append(ends, time.Since(t0).Nanoseconds())
					}
					parallel(n, func(i int) { fin(cs[i]) })
					f.drain()
					result("JOIN", map[string]any{"run": run, "peer": peer, "n": n, "episode": episode, "closed": loss, "carrier": admitted, "usable": good, "reference": baseline, "windows": sample, "end": ends})
				}
				f.done()
				f.dispose()
			}
		}
	}
}
