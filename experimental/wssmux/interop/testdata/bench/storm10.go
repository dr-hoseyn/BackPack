package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func init() {
	for _, n := range []int{100, 500, 1000, 2500, 5000, 10000} {
		commands["storm"+strconv.Itoa(n)] = func() {
			for _, mix := range []string{"idle", "mixed", "bulk"} {
				storm10(n, 4, mix, "peer", n)
			}
		}
	}
	commands["stormpressure"] = func() {
		for _, mode := range []string{"cpu", "memory"} {
			storm10(5000, 4, mode, "peer", 5000)
		}
	}
	commands["stormwave"] = func() {
		for _, b := range []int{5000, 128, 128, 5000} {
			storm10(5000, 4, "mixed", "peer", b)
		}
	}
	commands["stormcut"] = func() { storm10(5000, 4, "mixed", "control", 5000); storm10(5000, 4, "mixed", "single", 5000) }
	commands["stormbig"] = func() { storm10(25000, 8, "mixed", "single", 25000) }
	commands["trycut"] = func() { storm10(500, 4, "mixed", "single", 500) }
}

type relay10 struct {
	l net.Listener
	sync.Mutex
	legs [][2]net.Conn
}

func isolate(f *fixture) *relay10 {
	r := &relay10{l: localhost()}
	proxyAddr = r.l.Addr().String()
	go func() {
		for {
			a, e := r.l.Accept()
			if e != nil {
				return
			}
			b, e := net.DialTimeout("tcp4", f.hub, 5*time.Second)
			if e != nil {
				a.Close()
				continue
			}
			r.Lock()
			r.legs = append(r.legs, [2]net.Conn{a, b})
			r.Unlock()
			forward := func(a, b net.Conn) { defer a.Close(); defer b.Close(); _, _ = io.Copy(a, b) }
			go forward(a, b)
			go forward(b, a)
		}
	}()
	return r
}
func (r *relay10) drop(i int) {
	r.Lock()
	defer r.Unlock()
	for _, c := range r.legs[i] {
		c.Close()
	}
}
func (r *relay10) stop() {
	r.l.Close()
	r.Lock()
	defer r.Unlock()
	for _, pair := range r.legs {
		for _, c := range pair {
			c.Close()
		}
	}
	proxyAddr = ""
}

type bg10 struct {
	stop chan struct{}
	wg   sync.WaitGroup
	sync.Mutex
	vol      int64
	observed []int64
	failures map[int]int64
}

func roundTrip(c net.Conn, x, b []byte) error {
	_, e := c.Write(x)
	if e != nil {
		return e
	}
	_, e = io.ReadFull(c, b)
	if e == nil {
		need(bytes.Equal(x, b), "mismatched bytes")
	}
	return e
}
func traffic10(cs []net.Conn, groups [][]int, mode string) *bg10 {
	b := &bg10{stop: make(chan struct{}), failures: make(map[int]int64)}
	for _, g := range groups {
		for slot, i := range g[:2] {
			if slot == 1 && mode == "idle" {
				continue
			}
			b.wg.Add(1)
			go func() {
				defer b.wg.Done()
				size := 64
				if slot == 1 {
					size = 32768
				}
				c := cs[i]
				x := bytes.Repeat([]byte{byte(i + 1)}, size)
				buf := make([]byte, size)
				for {
					select {
					case <-b.stop:
						return
					default:
					}
					t := time.Now()
					err := roundTrip(c, x, buf)
					dt := time.Since(t).Nanoseconds()
					b.Lock()
					if err != nil {
						b.failures[i] = time.Since(origin).Nanoseconds()
						b.Unlock()
						return
					}
					if slot == 1 {
						b.vol += int64(2 * size)
					} else {
						b.observed = append(b.observed, dt)
					}
					b.Unlock()
					if slot == 0 {
						switch mode {
						case "idle":
							time.Sleep(50 * time.Millisecond)
						case "bulk":
							time.Sleep(10 * time.Millisecond)
						default:
							time.Sleep(time.Millisecond)
						}
					}
				}
			}()
		}
	}
	return b
}
func (b *bg10) halt() { close(b.stop); b.wg.Wait() }
func (b *bg10) windows(tag string, cycles int) {
	t := time.Now()
	for j := 0; j < cycles; j++ {
		time.Sleep(time.Second / 2)
		b.Lock()
		ns := time.Since(t).Nanoseconds()
		t = time.Now()
		r := map[string]any{"Tag": tag, "At": time.Since(origin).Nanoseconds(), "Ns": ns, "Bytes": b.vol, "Lat": quant(b.observed)}
		b.observed = nil
		b.vol = 0
		b.Unlock()
		result("RANGE", r)
	}
}

type restored10 struct {
	Index                      int
	Start, TCP, Prelude, First int64
	Err                        string
}

func restore10(f *fixture, cs []net.Conn, lost []int, width int) []restored10 {
	rows := make([]restored10, len(lost))
	ports := make([]int, len(lost))
	chunks(len(lost), width, func(j int) {
		i := lost[j]
		r := &rows[j]
		r.Index = i
		r.Start = time.Since(origin).Nanoseconds()
		c, err := net.DialTimeout("tcp4", f.local, 10*time.Second)
		if err != nil {
			r.Err = err.Error()
			return
		}
		r.TCP = time.Since(origin).Nanoseconds()
		ports[j] = c.LocalAddr().(*net.TCPAddr).Port
		check(c.SetDeadline(time.Now().Add(10 * time.Second)))
		x := []byte{byte(i), byte(i >> 8), 2, 7, 9}
		if e := roundTrip(c, x, make([]byte, len(x))); e != nil {
			c.Close()
			r.Err = e.Error()
			return
		}
		r.First = time.Since(origin).Nanoseconds()
		check(c.SetDeadline(deadline(f)))
		cs[i] = c
	})
	for j, p := range ports {
		if v, ok := admissions.Load(p); ok && v.(int64) >= rows[j].Start {
			rows[j].Prelude = v.(int64)
		}
	}
	return rows
}
func busy10(mode string) func() {
	switch mode {
	case "cpu":
		stop := make(chan struct{})
		for range 3 {
			go func() {
				for {
					select {
					case <-stop:
						return
					default:
					}
					for i := range 300000 {
						_ = i
					}
					runtime.Gosched()
				}
			}()
		}
		return func() { close(stop) }
	case "memory":
		size := (health() - 420*1024) * 1024
		need(size > 0, "pressure margin")
		m, err := syscall.Mmap(-1, 0, size, syscall.PROT_WRITE|syscall.PROT_READ, syscall.MAP_PRIVATE|syscall.MAP_ANON)
		check(err)
		for i := 0; i < size; i += 4096 {
			m[i] = 42
		}
		fmt.Println("PRESSURE", len(m), health())
		return func() { check(syscall.Munmap(m)) }
	}
	return func() {}
}
func monitor10(f *fixture) func() {
	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-quit:
				return
			case <-time.After(50 * time.Millisecond):
				result("PEAK", map[string]any{"At": time.Since(origin).Nanoseconds(), "CPU": [][]int64{tick(f.server), tick(f.client)}, "OS": machine(), "Proc": current(f), "S": f.server.status(), "C": f.client.status()})
			}
		}
	}()
	return func() { close(quit); <-done }
}
func storm10(n, k int, mode, fault string, width int) {
	holding = n > 10000
	budget = 125 * time.Second
	f := pair(n, k)
	defer f.dispose()
	origin = time.Now()
	admissions.Clear()
	assignments.Clear()
	result("STORM", map[string]any{"N": n, "Pool": k, "Mode": mode, "Fault": fault, "Width": width})
	var relay *relay10
	if fault != "peer" {
		relay = isolate(f)
		defer relay.stop()
	}
	pairStart(f)
	cs := open10(f, n)
	groups := map10(cs, k)
	release := busy10(mode)
	defer release()
	snap(f, "before")
	bg := traffic10(cs, groups, mode)
	bg.windows("base", 5)
	cut := time.Since(origin).Nanoseconds()
	fmt.Println("CUT", cut)
	switch fault {
	case "peer":
		f.client.cut()
	case "control":
		relay.drop(0)
	case "single":
		relay.drop(1)
	}
	var detection int64
	var failed int
	for {
		bg.Lock()
		failed = len(bg.failures)
		bg.Unlock()
		if failed > 0 {
			detection = time.Since(origin).Nanoseconds()
			break
		}
		need(time.Since(origin).Nanoseconds()-cut < 6e9, "no detected failure")
		time.Sleep(time.Millisecond)
	}
	// Classify exactly which cohort failed using a live probe on each link.
	affected := map[int]bool{}
	for {
		bg.Lock()
		for j, g := range groups {
			for _, id := range g[:2] {
				if _, ok := bg.failures[id]; ok {
					affected[j] = true
				}
			}
		}
		bg.Unlock()
		if fault == "single" && len(affected) > 0 || len(affected) == k {
			break
		}
		need(time.Since(origin).Nanoseconds()-cut < 6e9, "missing failure")
		time.Sleep(time.Millisecond)
	}
	if fault == "peer" {
		f.client = f.launch("Rust", "client")
	}
	f.ready()
	poolReady(f)
	ready := time.Since(origin).Nanoseconds()
	var lost []int
	for j, g := range groups {
		if affected[j] {
			lost = append(lost, g...)
		}
	}
	if fault == "single" {
		need(len(affected) == 1, "unrelated carrier failed")
	} else {
		need(len(lost) == n, "survivor after total loss")
	}
	bgs := map[int]bool{}
	for _, g := range groups {
		for _, id := range g[:2] {
			bgs[id] = true
		}
	}
	// Sample non-background sockets for EOF or reset, then retire stale users.
	var closed atomic.Int64
	chunks(len(lost), 128, func(i int) {
		id := lost[i]
		c := cs[id]
		if !bgs[id] {
			c.SetReadDeadline(time.Now().Add(time.Second * 6))
			nr, e := c.Read(make([]byte, 1))
			if er, ok := e.(net.Error); ok {
				need(!er.Timeout(), "unclosed stale stream")
			}
			need(nr == 0 && e != nil, "unexpected stale payload")
			closed.Add(1)
		}
		c.Close()
	})
	retired := time.Since(origin).Nanoseconds()
	end := monitor10(f)
	rows := restore10(f, cs, lost, width)
	end()
	var errors []int
	for _, row := range rows {
		if row.Err != "" {
			errors = append(errors, row.Index)
		}
	}
	if len(errors) > 0 {
		retry := restore10(f, cs, errors, 32)
		result("RETRY", retry)
		for _, r := range retry {
			need(r.Err == "", "failed retry")
		}
	}
	bg.halt()
	result("RETURN", map[string]any{"Cut": cut, "Detection": detection, "Ready": ready, "Retired": retired, "Lost": len(lost), "VerifiedEOF": closed.Load(), "Affected": affected, "SurvivingBytes": bg.vol, "SurvivingSamples": len(bg.observed), "Errors": len(errors), "Background": bg.failures, "Rows": rows, "Resumed": time.Since(origin).Nanoseconds()})
	for j, g := range groups {
		if !affected[j] {
			for _, id := range g {
				_, bad := bg.failures[id]
				need(!bad, "survivor loss")
			}
		}
	}
	bg = traffic10(cs, groups, mode)
	bg.windows("after", 12)
	bg.halt()
	need(len(bg.failures) == 0, "recovery did not persist")
	snap(f, "restored")
	chunks(n, 64, func(i int) { exchange(cs[i], []byte{byte(i), byte(i >> 8), 71}, make([]byte, 3)) })
	need(f.active.Load() == int64(n), "wrong restored population")
	close10(f, cs)
	snap(f, "drain")
	f.done()
	if relay != nil {
		relay.Lock()
		fmt.Println("DIALS", len(relay.legs))
		relay.Unlock()
	}
	fmt.Println("STORMOK", n, mode, fault, width)
	runtime.GC()
}
func init() {
	commands["ops"] = operations10
}

var smallFD bool
var admissions sync.Map

func operations10() {
	for i := 0; i < 8; i++ {
		f := pair(128, 2)
		pairStart(f)
		cs := open10(f, 128)
		if i%2 == 0 {
			p := f.client.cmd.Process
			check(p.Signal(syscall.SIGTERM))
			err := f.client.cmd.Wait()
			need(err != nil, "expected termination")
			fmt.Println("TERMINATED", err)
			for _, c := range cs {
				denied(c)
				c.Close()
			}
			f.client = f.launch("Rust", "client")
			f.ready()
			f.drain()
		} else {
			close10(f, cs)
		}
		snap(f, "cycle")
		f.done()
		f.dispose()
		fmt.Println("RESTART", i)
	}
	smallFD = true
	f := pair(128, 2)
	defer f.dispose()
	pairStart(f)
	// Constrain the server child only. The driver and client retain their limits.
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/limits", f.server.cmd.Process.Pid))
	check(err)
	fmt.Println(string(b))
	var cs []net.Conn
	for i := 0; i < 90; i++ {
		c := dial(f.local)
		check(c.SetDeadline(time.Now().Add(400 * time.Millisecond)))
		if err := roundTrip(c, []byte{9}, make([]byte, 1)); err != nil {
			fmt.Println("FD_BOUNDARY", len(cs), err)
			c.Close()
			break
		}
		check(c.SetDeadline(deadline(f)))
		cs = append(cs, c)
	}
	need(len(cs) > 8 && len(cs) < 64, "fd boundary")
	snap(f, "boundary")
	for _, c := range cs {
		exchange(c, []byte{1}, make([]byte, 1))
	}
	close10(f, cs)
	smallFD = false
	cs = open10(f, 16)
	close10(f, cs)
	snap(f, "reused")
	f.done()
	fmt.Println("FDRECOVERED")
}
