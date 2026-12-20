// Supplementary Linux process fixture. All peers execute serially.
package main

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

var oldArm, holding bool

func run9(mode string) {
	if mode == "reconnect" {
		reconnect8()
		return
	}
	for _, prefix := range []string{"hold", "busy", "go", "rust"} {
		if strings.HasPrefix(mode, prefix) {
			n, err := strconv.Atoi(strings.TrimPrefix(mode, prefix))
			check(err)
			need(n >= 1000 && n <= 25000, "admissions")
			holding = true
			order := []string{"Go", "Rust"}
			if n == 2500 || n == 8000 || n == 15000 || n == 25000 {
				order = []string{"Rust", "Go"}
			}
			if prefix == "go" {
				order = []string{"Go"}
			}
			if prefix == "rust" {
				order = []string{"Rust"}
			}
			for _, peer := range order {
				if !reside9(peer, n) {
					break
				}
				runtime.GC()
			}
			return
		}
	}
	rev := strings.HasSuffix(mode, "2")
	mode = strings.TrimSuffix(mode, "2")
	for _, w := range plan9(mode) {
		for k := range w.arms {
			idx := k
			if rev {
				idx = len(w.arms) - 1 - k
			}
			policy := w.arms[idx]
			peer := "Rust"
			oldArm = policy == "prior"
			if policy == "go" {
				peer = "Go"
			}
			measure(spec{w.kind, peer, "wss", policy, w.n, w.sec, 2, 1, 0, w.prof})
		}
	}
}

type work9 struct {
	kind   string
	n, sec int
	prof   bool
	arms   []string
}

func plan9(mode string) []work9 {
	var jobs []work9
	add := func(kind string, n, sec int, prof bool, arms ...string) {
		jobs = append(jobs, work9{kind, n, sec, prof, arms})
	}
	switch mode {
	case "single":
		for _, n := range []int{1, 4} {
			add("bulk", n, 8, false, "prior", "box", "ws16", "tls32", "oldbuf", "ahead32", "ahead")
		}
	case "lab", "heap":
		for _, n := range []int{1, 4, 16, 64, 256, 1024, 10, 20} {
			k := "bulk"
			if n >= 256 {
				k = "equal"
			}
			if n == 10 {
				k = "mix"
			}
			if n == 20 {
				k = "busy"
			}
			if mode == "heap" {
				add(k, n, 4, false, "prior", "box", "ahead")
			} else {
				add(k, n, 6, false, "prior", "box", "ahead", "pipe")
			}
		}
	case "prof":
		for _, n := range []int{1, 4, 64, 1024, 10, 20} {
			k := "bulk"
			if n == 1024 {
				k = "equal"
			}
			if n == 10 {
				k = "mix"
			}
			if n == 20 {
				k = "busy"
			}
			add(k, n, 3, true, "prior", "box", "ahead", "pipe")
		}
	case "perf":
		for _, n := range []int{1, 4, 16, 64, 256, 1024, 2048, 10, 20} {
			k := "bulk"
			if n >= 256 {
				k = "equal"
			}
			if n == 10 {
				k = "mix"
			}
			if n == 20 {
				k = "busy"
			}
			add(k, n, 3, true, "prior", "go", "final")
		}
	case "final":
		for _, n := range []int{1, 4, 16, 64, 256, 1024, 10} {
			k := "bulk"
			if n >= 256 {
				k = "equal"
			}
			if n == 10 {
				k = "mix"
			}
			add(k, n, 20, false, "prior", "go", "final")
		}
	case "scale":
		for _, n := range []int{1, 2, 4, 8, 16, 32, 64, 128, 256, 1024, 2048} {
			add("equal", n, 6, false, "go", "final")
			if n <= 256 {
				add("bulk", n, 6, false, "go", "final")
			}
		}
	case "mixed":
		for i, k := range []string{"one3", "busy", "varied", "burst", "slow"} {
			add(k, []int{4, 20, 16, 64, 6}[i], 10, false, "prior", "go", "final")
		}
	case "smoke":
		add("busy", 20, 1, true, "prior", "go", "final")
	default:
		panic("unknown job")
	}
	return jobs
}

// Snapshot service processes, guest memory and system-wide socket pressure.
func pressure9(tag string, peer string, n int, f *fixture) {
	m := map[string]int64{}
	for _, name := range []string{"meminfo", "net/sockstat", "net/sockstat6"} {
		b, err := os.ReadFile("/proc/" + name)
		if name == "net/sockstat6" && os.IsNotExist(err) {
			continue
		}
		check(err)
		for _, line := range strings.Split(string(b), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			if name == "meminfo" {
				v, err := strconv.ParseInt(fields[1], 10, 64)
				check(err)
				m[fields[0][:len(fields[0])-1]] = v
			} else {
				for i := 1; i+1 < len(fields); i += 2 {
					v, _ := strconv.ParseInt(fields[i+1], 10, 64)
					m[fields[0]+fields[i]] = v
				}
			}
		}
	}
	for i, c := range []*child{f.server, f.client} {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", c.cmd.Process.Pid))
		check(err)
		for _, line := range strings.Split(string(b), "\n") {
			a := strings.Fields(line)
			if len(a) == 3 && a[2] == "kB" {
				v, _ := strconv.ParseInt(a[1], 10, 64)
				m[fmt.Sprint(i, a[0])] = v
			}
		}
	}
	m["page_size"] = int64(os.Getpagesize())
	fmt.Print("SNAP ", tag, " ", peer, " ", n, " ")
	result("MEM", m)
}
func reside9(peer string, n int) bool {
	j := spec{"resident", peer, "wss", "final", n, 20, 2, 4, 0, true}
	f := setup(j)
	defer f.dispose()
	f.start(peer, peer)
	time.Sleep(500 * time.Millisecond)
	fmt.Println("LOAD", peer, n, health(), current(f))
	pressure9("base", peer, 0, f)
	all := make([]net.Conn, 0, n)
	stop := false
	for k := 0; k < n; k += 32 {
		batch := make([]net.Conn, min(32, n-k))
		parallel(len(batch), func(i int) {
			c := dial(f.local)
			exchange(c, []byte{byte(i)}, make([]byte, 1))
			batch[i] = c
		})
		all = append(all, batch...)
		if len(all)%1024 == 0 || len(all) == n {
			fmt.Println("RAMP", peer, len(all), health(), current(f))
		}
		if health() < 160*1024 || time.Until(deadline(f)) < 32*time.Second {
			stop = true
			break
		}
	}
	fmt.Println("RESIDENT", peer, len(all), stop, health(), current(f), proc(f))
	need(f.active.Load() == int64(len(all)), "active count")
	f.stats("resident")
	pressure9("loaded", peer, len(all), f)
	for epoch := range 20 {
		need(time.Until(deadline(f)) > 8*time.Second, "hold deadline")
		then := time.Now()
		active, loops := 16, 3
		if epoch >= 10 {
			active, loops = 64, 24
		}
		hist := make([][]int64, active)
		vol := make([]int, active)
		parallel(active, func(i int) {
			size := 64
			if epoch >= 10 {
				size = []int{64, 256, 1024, 32768}[i%4]
			}
			c := all[(epoch*64+i)%len(all)]
			payload := bytes.Repeat([]byte{byte(i + 1)}, size)
			buf := make([]byte, size)
			for range loops {
				if i == 0 {
					time.Sleep(2 * time.Millisecond)
				}
				at := time.Now()
				if epoch >= 10 && i == 3 {
					k, err := c.Write(payload)
					check(err)
					need(k == len(payload), "short body")
					time.Sleep(time.Millisecond)
					readExact9(c, buf)
					need(bytes.Equal(payload, buf), "delayed read")
				} else {
					exchange(c, payload, buf)
				}
				hist[i] = append(hist[i], time.Since(at).Nanoseconds())
				vol[i] += 2 * size
			}
		})
		time.Sleep(time.Second - time.Since(then))
		fmt.Println("HOLD", peer, epoch, health(), current(f))
		result("WINDOW", struct {
			Ns    int64
			Bytes []int
			Times [][]int64
		}{time.Since(then).Nanoseconds(), vol, hist})
		if epoch%5 == 4 {
			f.stats("hold")
			pressure9("epoch"+strconv.Itoa(epoch), peer, len(all), f)
		}
	}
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
	time.Sleep(200 * time.Millisecond)
	fmt.Println("AFTER_CLOSE", peer, elapsed.Nanoseconds(), health(), current(f), proc(f))
	pressure9("closed", peer, 0, f)
	f.stats("drain")
	f.done()
	fmt.Println("EXIT", peer, f.server.cpu+f.client.cpu)
	if stop {
		fmt.Println("CAP", peer, len(all))
	}
	return !stop
}
func readExact9(c net.Conn, b []byte) {
	for len(b) > 0 {
		n, e := c.Read(b)
		check(e)
		need(n > 0, "empty read")
		b = b[n:]
	}
}
