// Test-only controller. Both endpoints in one child. Never overlap children.
package network

import (
	"bytes"
	"context"
	"fmt"
	"github.com/xtaci/smux"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type bench6Pair struct {
	a, b *smux.Session
	mu   sync.Mutex
}
type bench6Flow struct{ x, y *smux.Stream }

func b6pair(secure bool) *bench6Pair {
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	s6check(e)
	defer l.Close()
	ch := make(chan *smux.Session, 1)
	go func() {
		raw, e := l.Accept()
		s6check(e)
		c := s6accept(raw, secure, "bench", 2)
		ch <- s6mux(c, true, secure, 2, "bench")
	}()
	c := s6dial(l.Addr().String(), "/tunnel", secure, "bench", 2)
	b := s6mux(c, false, secure, 2, "bench")
	return &bench6Pair{a: <-ch, b: b}
}
func (p *bench6Pair) open() bench6Flow {
	p.mu.Lock()
	defer p.mu.Unlock()
	x := s6stream(p.a, true)
	y := s6stream(p.b, false)
	s6require(x.ID() == y.ID(), "id")
	return bench6Flow{x, y}
}
func (p *bench6Pair) close() {
	p.a.CloseAsync()
	p.b.CloseAsync()
	<-p.a.WireClosed()
	<-p.b.WireClosed()
	for _, s := range []*smux.Session{p.a, p.b} {
		u, _ := s.ReceiveBufferUsage()
		s6require(u == 0 && s.NumStreams() == 0, "cleanup")
	}
}
func b6write(s *smux.Stream, b []byte) {
	n, e := s.Write(b)
	s6check(e)
	s6require(n == len(b), "write")
}
func b6read(s *smux.Stream, b []byte) { _, e := io.ReadFull(s, b); s6check(e) }
func (f bench6Flow) close() {
	s6check(f.x.CloseWrite())
	s6check(f.y.CloseWrite())
	var b [1]byte
	for _, s := range []*smux.Stream{f.x, f.y} {
		n, e := s.Read(b[:])
		s6require(n == 0 && e == io.EOF, "EOF")
	}
}
func (f bench6Flow) exchange(data, buf []byte) {
	b6write(f.x, data)
	b6read(f.y, buf)
	s6require(bytes.Equal(data, buf), "request")
	b6write(f.y, buf)
	b6read(f.x, buf)
	s6require(bytes.Equal(data, buf), "reply")
}
func b6recovery(p *bench6Pair, n, releases int) {
	fast := p.open()
	defer fast.close()
	probe := bytes.Repeat([]byte{77}, 64)
	out := make([]byte, 64)
	for epoch := range releases {
		start := make(chan struct{})
		done := make(chan struct{}, 2*n)
		size := (32 << 20) / n
		var flows []bench6Flow
		var set [][2][]byte
		for j := range n {
			f := p.open()
			flows = append(flows, f)
			b6write(f.x, []byte{1})
			b6read(f.y, out[:1])
			data := bytes.Repeat([]byte{byte(j + 17)}, size)
			buf := make([]byte, size)
			set = append(set, [2][]byte{data, buf})
			go func() { b6write(f.x, data); done <- struct{}{} }()
			go func() { <-start; b6read(f.y, buf); done <- struct{}{} }()
		}
		until := time.Now().Add(4 * time.Second)
		for {
			u, _ := p.b.ReceiveBufferUsage()
			if u == n*262143 {
				break
			}
			if time.Now().After(until) {
				panic(fmt.Sprint("credit ", u))
			}
			time.Sleep(time.Millisecond)
		}
		fast.exchange(probe, out)
		time.Sleep(250 * time.Millisecond)
		used, _ := p.b.ReceiveBufferUsage()
		s6require(used == n*262143 && len(done) == 0, "unstable")
		var sent, rtt, due [200]int64
		end := make(chan time.Time, 1)
		go func() {
			for range 2 * n {
				<-done
			}
			end <- time.Now()
		}()
		release := time.Now()
		close(start)
		for i := range 200 {
			target := release.Add(time.Duration(i) * 500 * time.Microsecond)
			time.Sleep(time.Until(target))
			before := time.Now()
			fast.exchange(probe, out)
			at := time.Now()
			sent[i] = before.Sub(release).Nanoseconds()
			rtt[i] = at.Sub(before).Nanoseconds()
			due[i] = at.Sub(target).Nanoseconds()
		}
		drain := (<-end).Sub(release)
		for j, f := range flows {
			s6require(bytes.Equal(set[j][0], set[j][1]), "recovery")
			f.close()
		}
		fmt.Println("R", epoch, n, used, (32<<20)-used, drain.Nanoseconds())
		for i := range 200 {
			fmt.Println("S", epoch, i, sent[i], rtt[i], due[i])
		}
	}
}
func b6run(mode, kind string, secs int, profile bool) {
	if kind == "setup9" {
		setup9(secs)
		return
	}
	if kind == "cold" || kind == "touched" || strings.HasPrefix(kind, "pure") || kind == "wide" || kind == "deep" || kind == "slow" || kind == "churn9" {
		p := b6pair(true)
		defer p.close()
		scenario9(p, kind, secs)
		return
	}
	secure := mode == "wss"
	if strings.HasPrefix(kind, "recover") {
		p := b6pair(secure)
		defer p.close()
		n, _ := strconv.Atoi(kind[7:])
		b6recovery(p, n, secs)
		return
	}
	var p *bench6Pair
	if kind != "restart" {
		p = b6pair(secure)
		defer p.close()
	}
	var flows []bench6Flow
	count, workers, dynamic := 1, 1, 0
	switch kind {
	case "multi":
		count = 4
		workers = 4
	case "many", "many256", "many2048":
		count = 1024
		if kind == "many256" {
			count = 256
		} else if kind == "many2048" {
			count = 2048
		}
		workers = 64
		dynamic = 4
	case "mix":
		count = 10
		workers = 10
	case "churn":
		count = 0
		workers = 0
		dynamic = 8
	case "restart":
		count = 0
		workers = 0
		dynamic = 1
	}
	for range count {
		flows = append(flows, p.open())
	}
	hist := make([]atomic.Uint64, 200001)
	var volume, bulk atomic.Uint64
	var wg sync.WaitGroup
	start := make(chan struct{})
	var begin time.Time
	var before, after runtime.MemStats
	for i := range workers + dynamic {
		wg.Add(1)
		go func() {
			defer wg.Done()
			heavy := kind == "one" || kind == "multi" || kind == "mix" && i < 2
			size := 64
			if heavy {
				size = 131072
			} else if i < workers && strings.HasPrefix(kind, "many") {
				size = []int{64, 256, 1024, 4096}[i%4]
			}
			data := bytes.Repeat([]byte{byte(i%251 + 1)}, size)
			buf := make([]byte, size)
			var peer chan struct{}
			if heavy {
				f := flows[i]
				peer = make(chan struct{})
				go func() {
					b := make([]byte, size)
					for {
						_, err := io.ReadFull(f.y, b[:size/2])
						if err == io.EOF {
							break
						}
						s6check(err)
						b6write(f.y, data)
						b6read(f.y, b[size/2:])
						s6require(bytes.Equal(data, b), "bulk")
					}
					s6check(f.y.CloseWrite())
					close(peer)
				}()
			}
			<-start
			var bytesN, calls uint64
			idx := i
			for time.Since(begin) < time.Duration(secs)*time.Second {
				tick := time.Now()
				if heavy {
					f := flows[i]
					b6write(f.x, data)
					b6read(f.x, buf)
					s6require(bytes.Equal(data, buf), "bulk reply")
				} else if i >= workers {
					q := p
					if kind == "restart" {
						q = b6pair(secure)
					}
					f := q.open()
					f.exchange(data, buf)
					f.close()
					if kind == "restart" {
						q.close()
					}
				} else {
					flows[idx].exchange(data, buf)
					idx = (idx + workers) % count
				}
				if !heavy || kind != "mix" {
					hist[min(int(time.Since(tick).Microseconds()), 200000)].Add(1)
				}
				bytesN += uint64(2 * size)
				calls++
			}
			volume.Add(bytesN)
			if heavy {
				bulk.Add(calls)
				s6check(flows[i].x.CloseWrite())
				<-peer
				var one [1]byte
				_, e := flows[i].x.Read(one[:])
				s6require(e == io.EOF, "end")
			}
		}()
	}
	if profile {
		runtime.ReadMemStats(&before)
	}
	begin = time.Now()
	close(start)
	jobs := 0
	if profile {
		time.Sleep(200 * time.Millisecond)
		jobs = runtime.NumGoroutine()
	}
	wg.Wait()
	elapsed := time.Since(begin)
	if profile {
		runtime.ReadMemStats(&after)
	}
	fmt.Println("TOTAL", elapsed.Nanoseconds(), volume.Load(), bulk.Load(), after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc, jobs, 0, 0, 0, 0, 0)
	for i := range hist {
		if n := hist[i].Load(); n > 0 {
			fmt.Println("H", i, n)
		}
	}
}
func b6trial(engine, mode, kind string, sec int, prof bool) {
	args := []string{mode, kind, strconv.Itoa(sec), strconv.FormatBool(prof), engine}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	file := "./muxmeasure"
	if engine == "Prior" {
		file = "./prior"
	}
	if prof {
		file = "./muxalloc"
	}
	if engine == "Go" {
		file = "./gopeer"
		args = []string{"-test.run", "^TestS6Bench$", "-test.timeout=53s"}
	}
	cmd := exec.CommandContext(ctx, file, args...)
	cmd.Env = append(os.Environ(), "W7_POLICY="+engine, "B6_CHILD="+strings.Join([]string{mode, kind, strconv.Itoa(sec), strconv.FormatBool(prof)}, ","))
	var b bytes.Buffer
	cmd.Stdout = &b
	cmd.Stderr = os.Stderr
	start := time.Now()
	s6check(cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	hwm, rss, fds, procs := 0, 0, 0, 0
loop:
	for {
		select {
		case e := <-done:
			s6check(e)
			break loop
		case <-ticker.C:
			path := fmt.Sprintf("/proc/%d/", cmd.Process.Pid)
			status, _ := os.ReadFile(path + "status")
			for _, line := range strings.Split(string(status), "\n") {
				var v int
				if _, e := fmt.Sscanf(line, "VmHWM: %d", &v); e == nil {
					hwm = max(hwm, v)
				}
				if _, e := fmt.Sscanf(line, "VmRSS: %d", &v); e == nil && v > 0 {
					rss = v
				}
				if _, e := fmt.Sscanf(line, "Threads: %d", &v); e == nil {
					procs = max(procs, v)
				}
			}
			entries, _ := os.ReadDir(path + "fd")
			fds = max(fds, len(entries))
		}
	}
	fmt.Println("TRIAL", engine, mode, kind, sec, prof, time.Since(start).Nanoseconds(), (cmd.ProcessState.UserTime() + cmd.ProcessState.SystemTime()).Nanoseconds(), rss, hwm, fds, procs)
	fmt.Print(b.String())
}
func TestS6Bench(t *testing.T) {
	if f := os.Getenv("B6_CHILD"); f != "" {
		p := strings.Split(f, ",")
		s, _ := strconv.Atoi(p[2])
		b6run(p[0], p[1], s, p[3] == "true")
		return
	}
	m := os.Getenv("S6_MODE")
	if m == "" {
		t.Skip()
	}
	if strings.HasPrefix(m, "s9") {
		controller9(m)
		return
	}
	if m == "recovery" {
		for i := range 2 {
			for _, k := range []string{"recover1", "recover4"} {
				engines := []string{"Go", "Rust"}
				if i == 1 {
					engines = []string{"Rust", "Go"}
				}
				for _, engine := range engines {
					b6trial(engine, "wss", k, 8, false)
				}
			}
		}
		return
	}
	mode := "wss"
	if m == "mxws" {
		mode = "ws"
	}
	for _, profile := range []bool{false, true} {
		sec := 20
		if profile {
			sec = 2
		}
		if m == "quick" {
			sec = 1
			if profile {
				break
			}
		}
		if m == "tune" {
			if !profile {
				sec = 8
			}
			for _, kind := range []string{"multi", "mix"} {
				for _, engine := range []string{"Base", "Cache", "Prefix", "Burst", "Pair", "Rust", "Base"} {
					b6trial(engine, mode, kind, sec, profile)
				}
			}
			continue
		}
		if m == "core" || m == "coreback" {
			order := []string{"Go", "Rust"}
			if m == "coreback" {
				order = []string{"Rust", "Go"}
			}
			for _, layer := range []string{"ws", "wss"} {
				for _, kind := range []string{"one", "multi", "mix", "churn"} {
					for _, engine := range order {
						b6trial(engine, layer, kind, sec, profile)
					}
				}
			}
			continue
		}
		if m == "scale" {
			for _, k := range []string{"many256", "many", "many2048"} {
				for _, e := range []string{"Rust", "Go"} {
					b6trial(e, mode, k, sec, profile)
				}
			}
			continue
		}
		if m == "sched" {
			for _, e := range []string{"Rust", "Short", "Batch", "NoReuse", "Rust", "Direct"} {
				k := "mix"
				if e == "Direct" {
					k = "many"
				}
				b6trial(e, mode, k, sec, profile)
			}
			continue
		}
		for _, k := range []string{"one", "multi", "many", "mix", "churn", "restart"} {
			for _, e := range []string{"Go", "Rust"} {
				b6trial(e, mode, k, sec, profile)
			}
		}
	}
	if m == "quick" {
		for _, e := range []string{"Go", "Rust"} {
			b6trial(e, "wss", "recover1", 1, false)
			b6trial(e, "wss", "recover4", 1, false)
		}
	}
}
func setup9(rounds int) {
	type sample struct {
		tcp, tls, ws, mux, open, usable int64
		id                              int
	}
	for epoch := 0; epoch <= rounds; epoch++ {
		done := make(chan sample, 4)
		for id := range 4 {
			go func() {
				l, e := net.Listen("tcp4", "127.0.0.1:0")
				s6check(e)
				defer l.Close()
				ch := make(chan *smux.Session, 1)
				var marks sample
				t0 := time.Now()
				go func() {
					raw, e := l.Accept()
					s6check(e)
					marks.tcp = time.Since(t0).Nanoseconds()
					var tls time.Time
					c := timedAccept9(raw, true, "bench", 2, &tls)
					marks.tls = tls.Sub(t0).Nanoseconds()
					marks.ws = time.Since(t0).Nanoseconds()
					ch <- s6mux(c, true, true, 2, "bench")
				}()
				c := s6dial(l.Addr().String(), "/tunnel", true, "bench", 2)
				b := s6mux(c, false, true, 2, "bench")
				p := &bench6Pair{a: <-ch, b: b}
				marks.mux = time.Since(t0).Nanoseconds()
				f := p.open()
				marks.open = time.Since(t0).Nanoseconds()
				f.exchange(bytes.Repeat([]byte{1}, 64), make([]byte, 64))
				marks.usable = time.Since(t0).Nanoseconds()
				f.close()
				p.close()
				marks.id = id
				done <- marks
			}()
		}
		for range 4 {
			s := <-done
			fmt.Println("A", epoch, s.id, s.tcp, s.tls, s.ws, s.mux, s.open, s.usable)
		}
	}
}
func scenario9(p *bench6Pair, kind string, releases int) {
	pure := strings.HasPrefix(kind, "pure")
	n := 4
	if pure {
		var e error
		n, e = strconv.Atoi(kind[4:])
		s6check(e)
	}
	if kind == "deep" {
		n = 256
	}
	if kind == "wide" {
		n = 64
	}
	size := (32 << 20) / n
	q := 262143
	if n == 256 {
		q = 65535
	}
	var fast bench6Flow
	probes := 0
	if !pure {
		fast = p.open()
		defer fast.close()
		probes = 200
	}
	probe := bytes.Repeat([]byte{77}, 64)
	out := make([]byte, 64)
	for epoch := range releases {
		gate := make(chan struct{})
		sends, reads := make(chan time.Time, n), make(chan time.Time, n)
		var flows []bench6Flow
		var set [][2][]byte
		for j := range n {
			f := p.open()
			flows = append(flows, f)
			b6write(f.x, []byte{1})
			b6read(f.y, out[:1])
			b := bytes.Repeat([]byte{byte(j%251 + 1)}, size)
			dst := make([]byte, size)
			if kind == "touched" {
				for k := 0; k < size; k += 4096 {
					dst[k] = 255
				}
			}
			set = append(set, [2][]byte{b, dst})
			go func() {
				if n == 256 {
					b6write(f.x, b[:q])
					<-gate
					b6write(f.x, b[q:])
				} else {
					b6write(f.x, b)
				}
				sends <- time.Now()
			}()
			go func() {
				<-gate
				if kind == "slow" && j == 0 {
					for k := 0; k < size; k += 65536 {
						time.Sleep(time.Millisecond)
						b6read(f.y, dst[k:k+65536])
					}
				} else {
					b6read(f.y, dst)
				}
				reads <- time.Now()
			}()
		}
		until := time.Now().Add(8 * time.Second)
		for {
			used, _ := p.b.ReceiveBufferUsage()
			if used == n*q {
				break
			}
			s6require(time.Now().Before(until), "queue deadline")
			time.Sleep(time.Millisecond)
		}
		if !pure {
			fast.exchange(probe, out)
		}
		time.Sleep(250 * time.Millisecond)
		used, _ := p.b.ReceiveBufferUsage()
		s6require(used == n*q && len(sends) == 0 && len(reads) == 0, "unstable")
		aux := make(chan struct{})
		if kind == "churn9" {
			go func() {
				<-gate
				for range 64 {
					f := p.open()
					f.exchange(bytes.Repeat([]byte{31}, 64), make([]byte, 64))
					f.close()
				}
				close(aux)
			}()
		} else {
			close(aux)
		}
		var sent, rtt, due [200]int64
		faults := func() int64 {
			if kind != "cold" && kind != "touched" {
				return 0
			}
			raw, err := os.ReadFile("/proc/self/stat")
			s6check(err)
			val, err := strconv.ParseInt(strings.Fields(string(raw))[9], 10, 64)
			s6check(err)
			return val
		}
		atStart := faults()
		release := time.Now()
		close(gate)
		for i := range probes {
			target := release.Add(time.Duration(i) * 500 * time.Microsecond)
			time.Sleep(time.Until(target))
			before := time.Now()
			fast.exchange(probe, out)
			at := time.Now()
			sent[i] = before.Sub(release).Nanoseconds()
			rtt[i] = at.Sub(before).Nanoseconds()
			due[i] = at.Sub(target).Nanoseconds()
		}
		var sr, rr int64
		for range n {
			sr = max(sr, (<-sends).Sub(release).Nanoseconds())
			rr = max(rr, (<-reads).Sub(release).Nanoseconds())
		}
		<-aux
		faultCount := faults() - atStart
		for j, f := range flows {
			s6require(bytes.Equal(set[j][0], set[j][1]), "release")
			f.close()
		}
		fmt.Println("R", epoch, n, used, (32<<20)-used, max(sr, rr))
		fmt.Println("D", epoch, sr, rr, -1, -1)
		if kind == "cold" || kind == "touched" {
			fmt.Println("F", epoch, faultCount)
		}
		for i := range probes {
			fmt.Println("S", epoch, i, sent[i], rtt[i], due[i])
		}
	}
}
func controller9(mode string) {
	switch mode {
	case "s9faults":
		for _, list := range [][]string{{"Go", "Rust"}, {"Rust", "Go"}} {
			kinds := []string{"cold", "touched"}
			if list[0] == "Rust" {
				kinds = []string{"touched", "cold"}
			}
			for _, kind := range kinds {
				for _, eng := range list {
					b6trial(eng, "wss", kind, 8, false)
				}
			}
		}
	case "s9loadrec":
		for turn := range 2 {
			order := []string{"Go", "Rust"}
			if turn == 1 {
				order = []string{"Rust", "Go"}
			}
			for _, k := range []string{"pure1", "pure4", "pure16", "pure64", "pure256"} {
				for _, eng := range order {
					b6trial(eng, "wss", k, 5, false)
				}
			}
		}
	case "s9control":
		for turn := range 2 {
			for _, kind := range []string{"recover1", "recover4"} {
				order := []string{"Prior", "box", "ahead32", "ahead"}
				if turn == 1 {
					order = []string{"ahead", "ahead32", "box", "Prior"}
				}
				for _, eng := range order {
					b6trial(eng, "wss", kind, 6, false)
				}
			}
		}
	case "s9recover", "s9recback":
		for _, kind := range []string{"recover1", "recover4", "recover8", "recover16"} {
			order := []string{"Prior", "Go", "Rust"}
			if mode == "s9recback" {
				order = []string{"Rust", "Go", "Prior"}
			}
			for _, eng := range order {
				b6trial(eng, "wss", kind, 8, false)
			}
		}
	case "s9matrix", "s9matrix2":
		for _, kind := range []string{"wide", "deep", "slow", "churn9", "setup9"} {
			order := []string{"Go", "Rust"}
			if mode == "s9matrix2" {
				order = []string{"Rust", "Go"}
			}
			it := 6
			if kind == "setup9" {
				it = 16
			}
			for _, eng := range order {
				b6trial(eng, "wss", kind, it, false)
			}
		}
	case "s9trace":
		for _, kind := range []string{"recover1", "recover4", "recover8", "recover16", "wide", "deep", "slow", "churn9"} {
			b6trial("Rust", "wss", kind, 4, true)
		}
	default:
		panic("missing case")
	}
}
