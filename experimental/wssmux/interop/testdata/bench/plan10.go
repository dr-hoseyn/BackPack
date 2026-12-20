// Driver only. No service code is compiled here.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var family15 string
var stamp15 time.Time
var acc15 []request15

func init() {
	for _, label := range strings.Fields("a d m l q e h r u c j t b f w i x g k v o p y z") {
		for idx := 0; idx < 6; idx++ {
			commands["y"+label+strconv.Itoa(idx)] = func() { do15(label, idx) }
		}
	}
}
func do15(label string, idx int) {
	family15 = "b"
	mode13 = "y" + label
	arms := []string{"Go", "Step", "Trial"}
	if label == "z" {
		arms = []string{"Step", "Trial"}
	}
	if label == "p" {
		arms = []string{"Step", "Trial"}
	}
	if idx >= len(arms) {
		for i, j := 0, len(arms)-1; i < j; i, j = i+1, j-1 {
			arms[i], arms[j] = arms[j], arms[i]
		}
	}
	off := idx % len(arms)
	arms = append(append([]string{}, arms[off:]...), arms[:off]...)
	result("ORDER16", map[string]any{"Family": label, "Index": idx, "Order": arms, "UTC": time.Now().UTC().Format(time.RFC3339Nano), "Uptime": read10("/proc/uptime")})
	run := func(kind string, n, sec, pool int) {
		basePool := pool
		for _, arm := range arms {
			pool = basePool
			peer := select13(arm)
			workers := 2
			if arm == "Trial" && (label == "r" || label == "c" || label == "e" || label == "k" || label == "u") {
				pool = 4
			}
			policy := arm
			if arm == "One" {
				stepArm = true
				workers = 1
			}
			if peer == "Rust" {
				policy = "Step"
			}
			measure(spec{kind, peer, "wss", policy, n, sec, workers, pool, 0, false})
			end13()
		}
	}
	switch label {
	case "p":
		mode13 = "ycut"
		for _, a := range arms {
			replace13(select13(a), 128)
			end13()
		}
	case "m":
		mode13 = "ymeter"
		run("busy", 1024, 16, 4)
	case "f":
		mode13 = "ymeter"
		run("bulk", 4, 12, 4)
	case "r":
		run("busy", 1024, 20, 4)
	case "b":
		run("bulk", 4, 12, 4)
		run("bulk", 64, 8, 4)
	case "z":
		run("busy", 1024, 7, 4)
	default:
		panic("unknown mode")
	}
}

type request15 struct {
	Dial, Echo, End, FirstStart, FirstStop int64
}
type slices15 struct {
	Counts [3]map[int64]int
	Bytes  [3]int64
	Max    [3]int64
}

func (s *slices15) add(at, d int64, size int) {
	k := 0
	if at >= 500000000 {
		k++
	}
	if at >= 2000000000 {
		k++
	}
	if s.Counts[k] == nil {
		s.Counts[k] = map[int64]int{}
	}
	s.Counts[k][d/1000]++
	s.Bytes[k] += int64(size) * 2
	s.Max[k] = max(s.Max[k], d)
}
func merge15(rows []slices15) slices15 {
	var out slices15
	for i := range 3 {
		out.Counts[i] = map[int64]int{}
		for _, r := range rows {
			out.Bytes[i] += r.Bytes[i]
			out.Max[i] = max(out.Max[i], r.Max[i])
			for v, n := range r.Counts[i] {
				out.Counts[i][v] += n
			}
		}
	}
	return out
}
func fault15(pid int) []int64 {
	s := strings.Fields(read10(fmt.Sprintf("/proc/%d/stat", pid)))
	out := []int64{}
	for _, i := range []int{9, 11, 13, 14, 19, 23, 38} {
		n, e := strconv.ParseInt(s[i], 10, 64)
		check(e)
		out = append(out, n)
	}
	return out
}
func snapshot15(f *fixture, tag string, at time.Time) {
	a := time.Now()
	result("STAMP15", map[string]any{"Tag": tag, "FromStart": a.Sub(stamp15).Nanoseconds(), "UTC": a.UTC().Format(time.RFC3339Nano), "Time": a.Sub(at).Nanoseconds(), "S": fault15(f.server.cmd.Process.Pid), "C": fault15(f.client.cmd.Process.Pid), "D": fault15(os.Getpid()), "Elapsed": time.Since(a).Nanoseconds()})
}
func tls15(f *fixture) {
	roots := x509.NewCertPool()
	pem, e := os.ReadFile("ca.pem")
	check(e)
	need(roots.AppendCertsFromPEM(pem), "CA")
	cfg := &tls.Config{ServerName: "test.local", RootCAs: roots}
	for i := range 2 {
		before := time.Now()
		c, e := net.DialTimeout("tcp4", f.hub, 2*time.Second)
		check(e)
		tcp := time.Now()
		check(c.SetDeadline(tcp.Add(5 * time.Second)))
		gate := tls.Client(c, cfg)
		check(gate.Handshake())
		dt := time.Since(tcp).Nanoseconds()
		state := gate.ConnectionState()
		result("TLS15", []int64{int64(i), tcp.Sub(before).Nanoseconds(), dt, int64(state.Version), int64(state.CipherSuite)})
		gate.Close()
	}
}
func launch15(f *fixture, j spec) {
	stamp15 = time.Now()
	if j.Profile {
		f.env = append(f.env, "W7_TRACE_CARRIERS=1")
	}
	f.server = f.launch(j.Peer, "server")
	spawned := time.Since(stamp15).Nanoseconds()
	for {
		c, e := net.DialTimeout("tcp4", f.hub, 150*time.Millisecond)
		if e == nil {
			c.Close()
			break
		}
		need(time.Since(stamp15) < 6*time.Second, "no listener")
		time.Sleep(2 * time.Millisecond)
	}
	listener := time.Since(stamp15).Nanoseconds()
	f.client = f.launch(j.Peer, "client")
	cspawn := time.Since(stamp15).Nanoseconds()
	until := time.Now().Add(12 * time.Second)
	first := int64(0)
	for {
		client := f.client.status()[1]
		if first == 0 {
			first = time.Since(stamp15).Nanoseconds()
		}
		if client > 0 && f.server.status()[1] > 0 {
			break
		}
		need(time.Now().Before(until), "no session")
		time.Sleep(2 * time.Millisecond)
	}
	result("LAUNCH15", []int64{spawned, listener, cspawn, first, time.Since(stamp15).Nanoseconds()})
	snapshot15(f, "ready", stamp15)
}

// A single barrier-released exchange per user, without launching a new service.
func resume15(f *fixture, cs []net.Conn, j spec) {
	var ready, done sync.WaitGroup
	n := len(cs)
	ready.Add(n)
	done.Add(n)
	gate := make(chan struct{})
	rows := make([][3]int64, n)
	var at time.Time
	for i, c := range cs {
		go func() {
			defer done.Done()
			size, _ := sizes(j, i)
			src := make([]byte, size)
			dst := make([]byte, size)
			src[0] = byte(i)
			src[1] = byte(i >> 8)
			ready.Done()
			<-gate
			start := time.Since(at).Nanoseconds()
			exchange(c, src, dst)
			rows[i] = [3]int64{start, time.Since(at).Nanoseconds(), int64(size)}
		}()
	}
	ready.Wait()
	t0 := time.Now()
	time.Sleep(time.Second)
	snapshot15(f, "idle", t0)
	at = time.Now()
	close(gate)
	done.Wait()
	result("RESUME15", map[string]any{"Idle": at.Sub(t0).Nanoseconds(), "Elapsed": time.Since(at).Nanoseconds(), "Verified": f.active.Load(), "Rows": rows})
	snapshot15(f, "resumed", at)
}
