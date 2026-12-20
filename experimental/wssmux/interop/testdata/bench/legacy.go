// Local end-to-end harness. Each service runs in its own OS process.
// The load generator and echo backend never run inside the measured children.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"

	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func need(b bool, why string) {
	if !b {
		panic(why)
	}
}
func localhost() net.Listener { l, e := net.Listen("tcp4", "127.0.0.1:0"); check(e); return l }
func address() string         { l := localhost(); defer l.Close(); return l.Addr().String() }
func dial(addr string) net.Conn {
	c, e := net.DialTimeout("tcp4", addr, 5*time.Second)
	check(e)
	check(c.SetDeadline(time.Now().Add(budget)))
	return c
}
func exchange(c net.Conn, b, r []byte) {
	_, e := c.Write(b)
	check(e)
	_, e = io.ReadFull(c, r)
	check(e)
	need(bytes.Equal(b, r), "data mismatch")
}
func fin(c net.Conn) {
	check(c.(*net.TCPConn).CloseWrite())
	var a [1]byte
	n, e := c.Read(a[:])
	need(n == 0 && e == io.EOF, fmt.Sprint("FIN ", n, " ", e))
	c.Close()
}

type settings struct {
	mode, version, tls string
	proxy              bool
	pool, limit, per   int
	profile            bool
}

func defaults() settings { return settings{"wss", "2", "both", false, 1, 4096, 4096, false} }

type fixture struct {
	conf               settings
	ctx                context.Context
	cancel             context.CancelFunc
	hub, local, target string
	backend            net.Listener
	server, client     *child
	env                []string
	active             atomic.Int64
}
type child struct {
	cmd   *exec.Cmd
	input io.WriteCloser
	lines chan string
	cpu   int64
	rust  bool
}

func bin(name string) string {
	if runtime.GOOS == "windows" {
		return ".\\" + name + ".exe"
	}
	return "./" + name
}
func (f *fixture) program(peer, role string) *exec.Cmd {
	file := "go7"
	if peer == "Rust" {
		file = "w7"
		if f.conf.profile {
			file = "p7"
		}
	}
	if file == "w7" || file == "p7" {
		if file == "p7" && systemArm {
			file = "system"
		} else if arm13 == "Solo" || arm13 == "Pace" {
			file = map[string]string{"w7": "alt", "p7": "altp"}[file]
		} else if stepArm {
			file = map[string]string{"w7": "eight", "p7": "eightp"}[file]
		} else if oldArm {
			file = map[string]string{"w7": "prior", "p7": "priorp"}[file]
		}
	}
	cmd := exec.CommandContext(f.ctx, bin(file), role)
	if smallFD && role == "server" {
		cmd = exec.CommandContext(f.ctx, "/bin/sh", "-c", `ulimit -n 64 && exec "$@"`, "fd-test", bin(file), role)
	}
	cmd.Env = append(os.Environ(), f.env...)
	// Match the endpoint worker overrides in the comparison launcher.
	cmd.Env = append(cmd.Env, "GOMAXPROCS=3", "W7_WORKERS=3")
	if role == "client" && proxyAddr != "" {
		cmd.Env = append(cmd.Env, "W7_HUB="+proxyAddr)
	}
	cmd.Stderr = os.Stderr
	return cmd
}
func (f *fixture) launch(peer, role string) *child {
	cmd := f.program(peer, role)
	input, e := cmd.StdinPipe()
	check(e)
	output, e := cmd.StdoutPipe()
	check(e)
	t := &child{cmd: cmd, input: input, lines: make(chan string, 8), rust: peer == "Rust"}
	check(cmd.Start())
	go func() {
		defer close(t.lines)
		scan := bufio.NewScanner(output)
		for scan.Scan() {
			if traceLine(t, scan.Text()) {
				continue
			}
			if strings.HasPrefix(scan.Text(), "STATUS ") || scan.Text() == "DRAINING" {
				t.lines <- scan.Text()
			}
		}
	}()
	return t
}
func (t *child) status() []int64 {
	_, e := fmt.Fprintln(t.input, "status")
	check(e)
	select {
	case line, ok := <-t.lines:
		need(ok, "premature exit "+t.cmd.Path)
		var a []int64
		for _, f := range strings.Fields(line)[1:] {
			n, e := strconv.ParseInt(f, 10, 64)
			check(e)
			a = append(a, n)
		}
		need(len(a) >= 9, "status")
		return a
	case <-time.After(5 * time.Second):
		panic("status blocked")
	}
}
func (t *child) stop() {
	if t == nil || t.cmd.ProcessState != nil {
		return
	}
	_, e := fmt.Fprintln(t.input, "stop")
	check(e)
	t.input.Close()
	var final string
	for line := range t.lines {
		final = line
	}
	check(t.cmd.Wait())
	if t.rust {
		need(strings.HasPrefix(final, "STATUS 0 0 0 0 0 0 "), "residual Rust resources "+final)
	}
	t.cpu = (t.cmd.ProcessState.UserTime() + t.cmd.ProcessState.SystemTime()).Nanoseconds()
}
func (t *child) cut() {
	check(t.cmd.Process.Kill())
	_ = t.cmd.Wait()
}
func create(cfg settings) *fixture {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	f := &fixture{conf: cfg, ctx: ctx, cancel: cancel, backend: localhost(), hub: address(), local: address()}
	f.target = f.backend.Addr().String()
	f.env = []string{
		"W7_HUB=" + f.hub, "W7_MAP=" + f.local + "=" + f.target, "W7_ALLOW=" + f.target, "W7_TOKEN=public-loopback-only", "W7_NAME=test.local", "W7_CA=ca.pem", "W7_CERT=pki/valid.pem", "W7_KEY=pki/valid-key.pem", "W7_ADMIN=1", "W7_MODE=" + cfg.mode, "W7_VERSION=" + cfg.version, "W7_TLS=" + cfg.tls, "W7_WORKERS=2",
		"W7_SESSIONS=" + strconv.Itoa(cfg.pool), "W7_POOL=" + strconv.Itoa(cfg.pool), "W7_PER=" + strconv.Itoa(cfg.per), "W7_LIMIT=" + strconv.Itoa(cfg.limit), "W7_PROFILE=" + flag(cfg.profile), "W7_PROXY=" + flag(cfg.proxy), "GOMAXPROCS=2", "BP_WSSMUX_CONFIRM_ADMISSION=1"}
	go func() {
		for {
			c, err := f.backend.Accept()
			if err != nil {
				return
			}
			f.active.Add(1)
			go func() {
				defer c.Close()
				defer f.active.Add(-1)
				c.SetDeadline(time.Now().Add(budget))
				var buf []byte
				if holding {
					buf = make([]byte, 1024)
				} else {
					buf = make([]byte, 32768)
				}
				if cfg.proxy {
					_, e := io.ReadFull(c, buf[:28])
					if e != nil {
						return
					}
					if string(buf[:12]) != "\r\n\r\n\000\r\nQUIT\n" || buf[12] != 33 || buf[13] != 17 || buf[15] != 12 {
						return
					}
				}
				for {
					n, e := c.Read(buf[:])
					if n > 0 {
						if _, x := c.Write(buf[:n]); x != nil {
							return
						}
					}
					if e != nil {
						return
					}
				}
			}()
		}
	}()
	return f
}
func flag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}
func (f *fixture) ready() {
	until := time.Now().Add(12 * time.Second)
	for {
		if f.client.status()[1] > 0 && f.server.status()[1] > 0 {
			return
		}
		need(time.Now().Before(until), "no admitted carrier")
		time.Sleep(time.Millisecond * 25)
	}
}
func (f *fixture) start(a, b string) {
	f.server = f.launch(a, "server")
	until := time.Now().Add(6 * time.Second)
	for {
		c, e := net.DialTimeout("tcp4", f.hub, 150*time.Millisecond)
		if e == nil {
			c.Close()
			break
		}
		need(time.Now().Before(until), "no tunnel listener")
		time.Sleep(time.Millisecond * 30)
	}
	f.client = f.launch(b, "client")
	f.ready()
}
func (f *fixture) done() {
	f.client.stop()
	f.server.stop()
}
func (f *fixture) drain() {
	until := time.Now().Add(5 * time.Second)
	for {
		s, c := f.server.status(), f.client.status()
		if f.active.Load() == 0 && s[2] <= 0 && c[2] <= 0 && s[0] <= 0 && c[0] <= 0 {
			if s[1] > 0 && c[1] > 0 {
				return
			}
		}
		need(time.Now().Before(until), fmt.Sprint("leak ", s, c, f.active.Load()))
		time.Sleep(time.Millisecond * 20)
	}
}
func (f *fixture) dispose() { f.cancel(); f.backend.Close() }
func parallel(n int, fn func(int)) {
	var wg sync.WaitGroup
	failure := make(chan any, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					failure <- r
				}
			}()
			fn(i)
		}()
	}
	wg.Wait()
	close(failure)
	for v := range failure {
		panic(v)
	}
}
func verify(cfg settings, a, b string) {
	fmt.Println("CASE", a, b, cfg)
	raw := cfg.version == "legacy"
	if raw {
		cfg.version = "2"
	}
	f := create(cfg)
	if raw {
		f.env = append(f.env, "W7_RAW=1")
	}
	defer f.dispose()
	f.start(a, b)
	if cfg.mode == "wss" && cfg.version == "2" {
		p := f.program("Rust", "probe")
		check(p.Run())
		p = f.program("Rust", "probe")
		p.Env = append(p.Env, "W7_TOKEN=invalid")
		need(p.Run() != nil, "bad token")
	}
	parallel(16, func(i int) {
		c := dial(f.local)
		defer c.Close()
		data := bytes.Repeat([]byte{byte(i + 1)}, 262145+i)
		got := make([]byte, len(data))
		ch := make(chan error, 1)
		go func() {
			_, e := c.Write(data)
			if e == nil {
				e = c.(*net.TCPConn).CloseWrite()
			}
			ch <- e
		}()
		if i == 0 {
			time.Sleep(75 * time.Millisecond)
		}
		_, e := io.ReadFull(c, got)
		check(e)
		check(<-ch)
		need(bytes.Equal(data, got), "duplex")
		_, e = c.Read(got[:1])
		need(e == io.EOF, fmt.Sprint("expected EOF ", e))
	})
	for i := range 32 {
		c := dial(f.local)
		if i%7 == 0 {
			c.Close()
			continue
		}
		exchange(c, []byte{byte(i)}, make([]byte, 1))
		fin(c)
	}
	f.drain()
	if cfg.mode == "wss" && cfg.version == "2" {
		c := dial(f.local)
		exchange(c, []byte{8}, make([]byte, 1))
		f.client.cut()
		c.SetDeadline(time.Now().Add(6 * time.Second))
		_, err := c.Read(make([]byte, 1))
		need(err != nil, "undetected cut")
		if n, ok := err.(net.Error); ok && n.Timeout() {
			panic("stuck on client loss")
		}
		c.Close()
		f.client = f.launch(b, "client")
		f.ready()
		c = dial(f.local)
		exchange(c, []byte{22}, make([]byte, 1))
		fin(c)
		f.drain()
	}
	f.done()
	fmt.Println("CHECKED", a, b, cfg)
}

type sample struct{ RSS, HWM, FD, Tasks int }

func current(f *fixture) sample {
	var m sample
	for _, c := range []*child{f.server, f.client} {
		p := fmt.Sprintf("/proc/%d", c.cmd.Process.Pid)
		b, _ := os.ReadFile(filepath.Join(p, "status"))
		fields := strings.Fields(string(b))
		for i, k := range fields {
			if i+1 >= len(fields) {
				break
			}
			x, _ := strconv.Atoi(fields[i+1])
			switch k {
			case "VmRSS:":
				m.RSS += x
			case "VmHWM:":
				m.HWM += x
			case "Threads:":
				m.Tasks += x
			}
		}
		files, _ := os.ReadDir(filepath.Join(p, "fd"))
		m.FD += len(files)
	}
	return m
}
func (m *sample) merge(b sample) {
	m.RSS = max(m.RSS, b.RSS)
	m.HWM = max(m.HWM, b.HWM)
	m.FD = max(m.FD, b.FD)
	m.Tasks = max(m.Tasks, b.Tasks)
}
func (f *fixture) stats(label string) []int64 {
	a, b := f.server.status(), f.client.status()
	fmt.Println("STATE", label, a, b, f.active.Load())
	for i := range a {
		a[i] += b[i]
	}
	return a
}
func bench(engine, kind string, n, seconds int, profile bool) {
	fmt.Println("BEGIN", engine, kind, n, seconds, profile)
	cfg := defaults()
	cfg.profile = profile
	f := create(cfg)
	defer f.dispose()
	startProcess := time.Now()
	f.start(engine, engine)
	conns := make([]net.Conn, n)
	churn := kind == "churn"
	heavy := func(i int) bool { return kind == "bulk" || kind == "mix" && i < 2 }
	openOne := func(i int) {
		c := dial(f.local)
		exchange(c, []byte{byte(i)}, make([]byte, 1))
		conns[i] = c
	}
	for j := 0; j < n; j += 48 {
		parallel(min(48, n-j), func(i int) { openOne(j + i) })
	}
	if churn {
		parallel(n, func(i int) { fin(conns[i]) })
		f.drain()
	}
	time.Sleep(100 * time.Millisecond)
	before := current(f)
	m := before
	ready := make(chan struct{}, n)
	start := make(chan struct{})
	var begin time.Time
	var wg sync.WaitGroup
	hist := make([]atomic.Uint64, 500001)
	counts := make([]int64, n)
	sizes := make([]int, n)
	var samplesOrErr = make(chan any, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if err := recover(); err != nil {
					samplesOrErr <- err
				}
			}()
			size := 64
			if heavy(i) {
				size = 131072
			} else if kind == "small" {
				size = []int{64, 256, 1024, 4096}[i%4]
			}
			sizes[i] = size
			msg := bytes.Repeat([]byte{byte(1 + i%250)}, size)
			resp := make([]byte, size)
			c := conns[i]
			ready <- struct{}{}
			<-start
			total := int64(0)
			for time.Since(begin) < time.Duration(seconds)*time.Second {
				t := time.Now()
				if churn {
					c = dial(f.local)
				}
				if kind == "slow" && i == 0 {
					for j := range 4 {
						_, err := c.Write(msg[j*16 : j*16+16])
						check(err)
						time.Sleep(time.Millisecond)
					}
					time.Sleep(time.Millisecond * 20)
					_, err := io.ReadFull(c, resp)
					check(err)
					need(bytes.Equal(msg, resp), "slow")
				} else {
					exchange(c, msg, resp)
				}
				if churn {
					fin(c)
				}
				if kind != "mix" || !heavy(i) {
					hist[min(time.Since(t).Microseconds(), 500000)].Add(1)
				}
				total++
			}
			counts[i] = total
		}()
	}
	for range n {
		<-ready
	}
	var base, mid, last []int64
	if profile {
		base = f.stats("start")
	}
	begin = time.Now()
	close(start)
	ticker := time.NewTicker(100 * time.Millisecond)
	complete := make(chan time.Duration)
	go func() { wg.Wait(); complete <- time.Since(begin) }()
	var elapsed time.Duration
	done := false
	tick := 0
	for !done {
		select {
		case elapsed = <-complete:
			done = true
		case <-ticker.C:
			v := current(f)
			m.merge(v)
			tick++
			if tick%10 == 0 {
				fmt.Println("SAMPLE", tick, v)
			}
			if profile && tick == 3 {
				mid = f.stats("mid")
			}
		}
	}
	ticker.Stop()
	close(samplesOrErr)
	for x := range samplesOrErr {
		panic(x)
	}
	alloc, allocated, jobs := int64(-1), int64(-1), int64(-1)
	if profile {
		last = f.stats("end")
		alloc = last[7] - base[7]
		allocated = last[8] - base[8]
		jobs = mid[6]
	}
	var volume, ops, interactive int64
	for i, x := range counts {
		need(x > 0, "starvation")
		volume += x * int64(2*sizes[i])
		ops += x
		if kind != "mix" || !heavy(i) {
			interactive += x
		}
	}
	if !churn {
		parallel(n, func(i int) { fin(conns[i]) })
	}
	f.drain()
	time.Sleep(150 * time.Millisecond)
	end := current(f)
	f.stats("drained")
	f.done()
	fmt.Println("TOTAL", elapsed.Nanoseconds(), volume, ops, interactive, f.server.cpu+f.client.cpu, alloc, allocated, jobs)
	fmt.Println("RES", before, m, end)
	fmt.Println("PER", counts)
	for i := range hist {
		if k := hist[i].Load(); k > 0 {
			fmt.Println("H", i, k)
		}
	}
	fmt.Println("END", time.Since(startProcess).Nanoseconds())
}
func storm(peer string, n int) {
	cfg := defaults()
	f := create(cfg)
	defer f.dispose()
	f.start(peer, peer)
	fmt.Println("STORM", peer, n)
	for round := range 3 {
		live := make([]net.Conn, n)
		for j := 0; j < n; j += 48 {
			parallel(min(48, n-j), func(i int) {
				c := dial(f.local)
				exchange(c, []byte{11}, make([]byte, 1))
				live[i+j] = c
			})
		}
		f.stats("peak")
		fmt.Println("RESIDENT", round, current(f))
		time.Sleep(time.Second)
		parallel(32, func(i int) {
			size := 64
			if i < 2 {
				size = 65536
			}
			b := bytes.Repeat([]byte{byte(i)}, size)
			r := make([]byte, size)
			for range 24 {
				exchange(live[i], b, r)
			}
		})
		start := time.Now()
		if round == 1 {
			f.client.cut()
			for _, c := range live {
				c.Close()
			}
			f.client = f.launch(peer, "client")
			f.ready()
			c := dial(f.local)
			exchange(c, []byte{14}, make([]byte, 1))
			fin(c)
		} else {
			parallel(n, func(i int) {
				if i%3 == 0 {
					live[i].Close()
				} else {
					fin(live[i])
				}
			})
		}
		f.drain()
		fmt.Println("DRAIN", round, time.Since(start).Nanoseconds(), current(f))
		f.stats("drained")
	}
	f.done()
	fmt.Println("STORM_OK", peer)
}
func denied(c net.Conn) {
	defer c.Close()
	check(c.SetDeadline(time.Now().Add(time.Second * 4)))
	_, _ = c.Write([]byte{92})
	n, err := c.Read(make([]byte, 1))
	need(n == 0 && err != nil, "unexpected response")
	if nerr, ok := err.(net.Error); ok && nerr.Timeout() {
		panic("no rejection")
	}
}
func limits() {
	cfg := defaults()
	cfg.limit = 1
	f := create(cfg)
	defer f.dispose()
	f.start("Rust", "Rust")
	c := dial(f.local)
	exchange(c, []byte{1}, make([]byte, 1))
	denied(dial(f.local))
	exchange(c, []byte{2}, make([]byte, 1))
	fin(c)
	f.drain()
	fmt.Println("LIMIT OK")
	// Explicit shutdown keeps the accepted flow usable and rejects later work.
	c = dial(f.local)
	exchange(c, []byte{3}, make([]byte, 1))
	_, err := fmt.Fprintln(f.server.input, "drain")
	check(err)
	need(<-f.server.lines == "DRAINING", "grace")
	denied(dial(f.local))
	exchange(c, []byte{4}, make([]byte, 1))
	fin(c)
	var final string
	for line := range f.server.lines {
		final = line
	}
	check(f.server.cmd.Wait())
	need(strings.HasPrefix(final, "STATUS 0 0 0 0 0 0 "), "failed to drain")
	f.client.stop()
	fmt.Println("GRACE OK")
}
func targets() {
	cfg := defaults()
	f := create(cfg)
	defer f.dispose()
	dead := address()
	bad := address()
	dest := dead + "|" + f.target
	f.env = append(f.env, "W7_ALLOW="+dest, "W7_MAP="+f.local+"="+dest+";"+bad+"="+f.target)
	f.start("Rust", "Rust")
	denied(dial(bad))
	c := dial(f.local)
	exchange(c, []byte{1}, make([]byte, 1))
	fin(c)
	f.drain()
	f.done()
	fmt.Println("FALLBACK AND DENIAL OK")
}
func main() {
	b, e := os.ReadFile("pki/root.der")
	check(e)
	check(os.WriteFile("ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: b}), 0600))
	group := os.Args[1]
	if strings.HasPrefix(group, "s10") {
		run10(group[3:])
		fmt.Println("PASS", group)
		return
	}
	engines := []string{"Go", "Rust"}
	switch group {
	case "faults":
		limits()
		targets()
	case "ping", "check", "diagnostics":
		for _, pair := range [][2]string{{"Rust", "Rust"}, {"Go", "Rust"}, {"Rust", "Go"}, {"Go", "Go"}} {
			for _, p := range [][3]string{{"wss", "2", "both"}, {"wss", "1", "12"}, {"ws", "2", "both"}, {"ws", "1", "both"}, {"simple", "2", "13"}, {"wss", "auto", "both"}, {"wss", "legacy", "both"}} {
				if p[1] == "legacy" && pair[1] != "Rust" {
					continue
				}
				cfg := defaults()
				cfg.mode = p[0]
				cfg.version = p[1]
				cfg.tls = p[2]
				cfg.profile = group == "diagnostics"
				if p[1] == "auto" {
					cfg.proxy = true
					cfg.pool = 2
				}
				if group == "ping" && p[1] != "2" {
					continue
				}
				verify(cfg, pair[0], pair[1])
				if group == "ping" {
					break
				}
			}
		}
	case "main", "repeat", "profiles", "sizes", "stress", "smoke":
		type entry struct {
			k string
			n int
		}
		jobs := []entry{{"bulk", 1}, {"bulk", 4}, {"mix", 10}, {"churn", 8}}
		sec := 20
		if group == "repeat" {
			engines = []string{"Rust", "Go"}
			jobs = jobs[:3]
		}
		if group == "profiles" {
			sec = 2
		}
		if group == "smoke" {
			sec = 1
		}
		if group == "sizes" {
			sec = 6
			jobs = []entry{{"small", 16}, {"small", 64}, {"small", 256}, {"small", 1024}, {"small", 2048}, {"slow", 16}}
		}
		if group == "stress" {
			for _, p := range engines {
				storm(p, 1024)
			}
			break
		}
		for _, job := range jobs {
			for _, peer := range engines {
				bench(peer, job.k, job.n, sec, group == "profiles")
			}
		}
	default:
		panic("unknown job")
	}
	fmt.Println("PASS", group)
}
