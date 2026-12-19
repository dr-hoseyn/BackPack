// Process harness, Linux guest only. Traffic and test keys stay on loopback.
package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var budget = 110 * time.Second
var systemArm bool
var proxyAddr string
var origin = time.Now()
var commands = map[string]func(){}
var assignments sync.Map

func traceLine(t *child, s string) bool {
	switch {
	case strings.HasPrefix(s, "ASSIGN "):
		p := strings.Fields(s)
		k, _ := strconv.Atoi(p[1])
		v, _ := strconv.Atoi(p[2])
		assignments.Store(k, v)
		admissions.Store(k, time.Since(origin).Nanoseconds())
	case strings.HasPrefix(s, "LINK ") || strings.HasPrefix(s, "ENDLINK "):
		t.lines <- s
	case strings.HasPrefix(s, "HANDSHAKE ") || strings.HasPrefix(s, "SESSION "):
		fmt.Println("EVENT", time.Since(origin).Nanoseconds(), s)
	default:
		return false
	}
	return true
}
func links(t *child) [][]int64 {
	_, e := fmt.Fprintln(t.input, "detail")
	check(e)
	var rows [][]int64
	for {
		select {
		case line, ok := <-t.lines:
			need(ok, "missing links")
			p := strings.Fields(line)
			var r []int64
			for _, str := range p[1:] {
				v, e := strconv.ParseInt(str, 10, 64)
				check(e)
				r = append(r, v)
			}
			rows = append(rows, r)
			if p[0] == "ENDLINK" {
				return rows
			}
		case <-time.After(5 * time.Second):
			panic("detail timeout")
		}
	}
}
func chunks(n, b int, fn func(int)) {
	for lo := 0; lo < n; lo += b {
		parallel(min(b, n-lo), func(i int) { fn(i + lo) })
	}
}
func poolReady(f *fixture) {
	until := time.Now().Add(15 * time.Second)
	for f.server.status()[1] != int64(f.conf.pool) || f.client.status()[1] != int64(f.conf.pool) {
		need(time.Now().Before(until), "pool did not fill")
		time.Sleep(time.Millisecond * 5)
	}
}
func pair(n, k int) *fixture {
	f := setup(spec{"pop", "Rust", "wss", "final", n, 0, 2, k, 0, true})
	f.env = append(f.env, "W7_TRACE_CARRIERS=1")
	return f
}
func pairStart(f *fixture)   { f.start("Rust", "Rust"); poolReady(f) }
func read10(p string) string { b, _ := os.ReadFile(p); return string(b) }
func tick(c *child) []int64 {
	s := strings.Fields(read10(fmt.Sprintf("/proc/%d/stat", c.cmd.Process.Pid)))
	var a []int64
	for _, i := range []int{13, 14, 23} {
		x, e := strconv.ParseInt(s[i], 10, 64)
		check(e)
		a = append(a, x)
	}
	return a
}
func machine() map[string]string {
	m := map[string]string{}
	fields := strings.Split(read10("/proc/net/netstat"), "\n")
	for j, row := range fields {
		if strings.HasPrefix(row, "TcpExt: SyncookiesSent") && j+1 < len(fields) {
			keys, counts := strings.Fields(row), strings.Fields(fields[j+1])
			if len(keys) == len(counts) {
				for i, key := range keys {
					switch key {
					case "ListenOverflows", "ListenDrops", "TCPSynRetrans", "TCPTimeouts", "TCPBacklogDrop", "TCPMemoryPressures":
						m[key] = counts[i]
					}
				}
			}
		}
	}

	for _, p := range []string{"meminfo", "stat", "net/dev", "net/sockstat", "net/snmp"} {
		for _, line := range strings.Split(read10("/proc/"+p), "\n") {
			s := strings.Fields(line)
			if len(s) < 2 {
				continue
			}
			if strings.HasPrefix(s[0], "cpu") || s[0] == "TCP:" || s[0] == "Tcp:" || s[0] == "lo:" || s[0] == "MemTotal:" || s[0] == "MemFree:" || s[0] == "SUnreclaim:" || s[0] == "MemAvailable:" || s[0] == "Slab:" || s[0] == "KernelStack:" || s[0] == "PageTables:" {
				m[s[0]] = strings.Join(s[1:], " ")
			}
		}
	}
	return m
}
func snap(f *fixture, name string) {
	r := map[string]any{"Tag": name, "Ns": time.Since(origin).Nanoseconds(), "OS": machine(), "Proc": current(f), "Ticks": [][]int64{tick(f.server), tick(f.client)}, "Backend": f.active.Load(), "S": f.server.status(), "C": f.client.status(), "Server": links(f.server), "Client": links(f.client)}
	r["IO"] = proc(f)
	result("SNAP", r)
	need(health() > 140*1024, "low MemAvailable")
}
func connect10(f *fixture, i int) net.Conn {
	c := dial(f.local)
	x := []byte{byte(i), byte(i >> 8), 17}
	exchange(c, x, make([]byte, len(x)))
	return c
}
func open10(f *fixture, n int) []net.Conn {
	cs := make([]net.Conn, n)
	chunks(n, 32, func(i int) {
		cs[i] = connect10(f, i)
		if i%500 == 0 {
			need(health() > 170*1024, "low memory opening")
		}
	})
	need(f.active.Load() == int64(n), "unverified population")
	return cs
}
func close10(f *fixture, cs []net.Conn) {
	chunks(len(cs), 128, func(i int) { fin(cs[i]) })
	f.drain()
}
func quant(a []int64) []int64 {
	if len(a) == 0 {
		return nil
	}
	sort.Slice(a, func(i, j int) bool { return a[i] < a[j] })
	r := []int64{int64(len(a)), a[0]}
	for _, q := range []int{500, 950, 990, 999, 1000} {
		r = append(r, a[(q*len(a)+999)/1000-1])
	}
	return r
}
func soak10(sec, n, k int) {
	budget = time.Duration(sec+135) * time.Second
	f := pair(n, k)
	defer f.dispose()
	pairStart(f)
	origin = time.Now()
	snap(f, "start")
	cs := open10(f, n)
	snap(f, "warm")
	var total atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for id := 0; id < 4; id++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := cs[id]
			x := bytes.Repeat([]byte{byte(id + 2)}, 131072)
			r := make([]byte, len(x))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if id < 2 {
					exchange(c, x, r)
					total.Add(int64(len(x)))
					time.Sleep(25 * time.Millisecond)
				} else {
					for j := 0; j < 32768; j += 2048 {
						if id == 2 {
							time.Sleep(3 * time.Millisecond)
						}
						_, e := c.Write(x[j : j+2048])
						check(e)
					}
					for j := 0; j < 32768; j += 2048 {
						if id == 3 {
							time.Sleep(3 * time.Millisecond)
						}
						_, e := io.ReadFull(c, r[j:j+2048])
						check(e)
					}
					need(bytes.Equal(x[:32768], r[:32768]), "slow mismatch")
					total.Add(32768)
				}
			}
		}()
	}
	console, _ := os.OpenFile("/dev/console", os.O_WRONLY, 0)
	if console != nil {
		defer console.Close()
	}
	start := time.Now()
	var idx int
	for step := 1; step <= sec; step++ {
		time.Sleep(time.Until(start.Add(time.Duration(step-1) * time.Second)))
		timings := make([]int64, 128)
		parallel(8, func(i int) {
			for j := 0; j < 16; j++ {
				a := (idx+i*16+j)%(n-4) + 4
				t := time.Now()
				exchange(cs[a], []byte{byte(a), byte(a >> 8), byte(step), byte(j), 63, 78, 95, 101, 87, 68, 6, 81, 18, 0, 1, 1, 2, 2, 0, 0, 6, 6, 3, 7, 9, 2, 2, 2, 2, 2, 2, 2}, make([]byte, 32))
				timings[16*i+j] = time.Since(t).Nanoseconds()
			}
		})
		idx += 128
		change := 0
		if step%5 == 0 {
			change = 8
		}
		if step%60 == 0 || sec < 60 && step == 10 {
			change = n / 8
		}
		t := time.Now()
		chunks(change, 32, func(i int) {
			a := (step*7+i)%(n-4) + 4
			fin(cs[a])
			cs[a] = connect10(f, a)
		})
		result("WINDOW", map[string]any{"Sec": step, "Ns": time.Since(start).Nanoseconds(), "PacedBytes": total.Load(), "Interactive": timings, "Churn": change, "Restore": time.Since(t).Nanoseconds()})
		if step%10 == 0 || step == sec {
			snap(f, fmt.Sprint("t", step))
			need(f.active.Load() == int64(n) && f.server.status()[1] == int64(k), "population changed")
			if step%60 == 0 && console != nil {
				fmt.Fprintln(console, "SOAK", step, n, time.Since(start))
			}
		}
	}
	time.Sleep(time.Until(start.Add(time.Duration(sec) * time.Second)))
	close(stop)
	wg.Wait()
	fmt.Println("ELAPSED", time.Since(start).Nanoseconds(), total.Load())
	close10(f, cs)
	snap(f, "drain")
	time.Sleep(time.Second * 3)
	snap(f, "idle")
	f.done()
}
func run10(mode string) {
	switch mode {
	case "smoke":
		soak10(20, 1024, 4)
	case "half":
		soak10(1800, 1024, 4)
	case "hour":
		soak10(3600, 4096, 8)
	case "long":
		soak10(10800, 4096, 8)
	default:
		fn, ok := commands[mode]
		need(ok, "unknown command "+mode)
		fn()
	}
}
