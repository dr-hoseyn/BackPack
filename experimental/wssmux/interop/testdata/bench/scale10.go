package main

import (
	"bytes"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"
)

func init() {
	for _, k := range []int{1, 2, 4, 8, 16, 32} {
		commands["pop"+strconv.Itoa(k)] = func() { population(k, 25000, 20) }
	}
	commands["small"] = func() { population(4, 1024, 2) }
	for _, mode := range []string{"clean", "fair", "fairmix", "confirm", "diag", "sample", "testbench", "fan"} {
		for _, rev := range []bool{false, true} {
			key := mode
			if rev {
				key += "r"
			}
			commands[key] = func() { perf10(mode, rev) }
		}
	}
}
func perf10(mode string, rev bool) {
	arms := []string{"prior", "go", "final"}
	if rev {
		arms = []string{"final", "go", "prior"}
	}
	profile := mode == "diag" || mode == "sample"
	if mode == "sample" {
		arms = []string{"final"}
	}
	run := func(kind string, n, sec, pool int) {
		for _, policy := range arms {
			peer := "Rust"
			oldArm = policy == "prior"
			if policy == "go" {
				peer = "Go"
			}
			measure(spec{kind, peer, "wss", policy, n, sec, 2, pool, 0, profile})
		}
	}
	switch mode {
	case "testbench":
		run("busy", 1024, 3, 1)
	case "clean":
		for _, n := range []int{1, 4, 64} {
			run("bulk", n, 20, 1)
		}
		run("mix", 10, 20, 1)
	case "fair", "fairmix":
		kind := "equal"
		if mode == "fairmix" {
			kind = "busy"
		}
		for _, n := range []int{256, 512, 1024, 2048, 4096} {
			run(kind, n, 20, 1)
		}
	case "confirm":
		run("equal", 1024, 20, 1)
		run("busy", 1024, 20, 1)
	case "fan":
		for _, n := range []int{1024, 4096} {
			run("busy", n, 20, 4)
		}
	case "sample":
		for _, n := range []int{1, 4, 64} {
			run("bulk", n, 6, 1)
		}
		run("mix", 10, 6, 1)
		run("busy", 1024, 6, 1)
		run("equal", 1024, 6, 1)
	case "diag":
		for _, n := range []int{256, 512, 1024, 2048, 4096} {
			run("equal", n, 5, 1)
			run("busy", n, 5, 1)
		}
		run("busy", 1024, 5, 4)
		run("busy", 4096, 5, 4)
	}
}

type active10 struct {
	Index, Link, Size, Count int
	Max                      int64
	Times                    map[int64]int
}

func map10(cs []net.Conn, k int) [][]int {
	groups := make([][]int, k)
	until := time.Now().Add(4 * time.Second)
	for i, c := range cs {
		port := c.LocalAddr().(*net.TCPAddr).Port
		for {
			if id, ok := assignments.Load(port); ok {
				j := id.(int)
				groups[j] = append(groups[j], i)
				break
			}
			need(time.Now().Before(until), "assignment absent")
			time.Sleep(time.Millisecond)
		}
	}
	return groups
}
func popPhase(f *fixture, tag string, groups [][]int, cs []net.Conn, duration int) {
	k := len(groups)
	slots := make([]int, k)
	var rows []active10
	for i := range 64 {
		j := i % k
		if tag == "hot" {
			j = 0
			if i%8 == 7 {
				j = (i / 8) % min(4, k)
			}
		}
		size := 64
		if i < 32 {
			size = 32768
		}
		id := groups[j][slots[j]]
		slots[j]++
		rows = append(rows, active10{Index: id, Link: j, Size: size, Times: make(map[int64]int)})
	}

	var begin time.Time
	var armed, done sync.WaitGroup
	armed.Add(len(rows))
	done.Add(len(rows))
	start := make(chan struct{})
	for i := range rows {
		go func() {
			defer done.Done()
			a := &rows[i]
			x := bytes.Repeat([]byte{byte(i + 1)}, a.Size)
			b := make([]byte, len(x))
			c := cs[a.Index]
			armed.Done()
			<-start
			for time.Since(begin) < time.Duration(duration)*time.Second {
				t := time.Now()
				exchange(c, x, b)
				ns := time.Since(t).Nanoseconds()
				a.Times[ns/1000]++
				a.Max = max(a.Max, ns)
				a.Count++
				if a.Size == 64 {
					time.Sleep(2 * time.Millisecond)
				}
			}
		}()
	}
	armed.Wait()
	pre := [][]int64{tick(f.server), tick(f.client)}
	begin = time.Now()
	close(start)
	done.Wait()
	elapsed := time.Since(begin).Nanoseconds()
	post := [][]int64{tick(f.server), tick(f.client)}
	result("TRAFFIC", map[string]any{"Tag": tag, "Ns": elapsed, "Pre": pre, "Post": post, "Workers": rows})

	need(f.active.Load() == int64(len(cs)), "cohort changed")
}
func population(k, n, duration int) {
	holding = true
	budget = 160 * time.Second
	f := pair(n, k)
	defer f.dispose()
	pairStart(f)
	origin = time.Now()
	snap(f, "start")
	cs := open10(f, n)
	groups := map10(cs, k)
	result("GROUPS", groups)
	for _, s := range groups {
		need(len(s) >= n/k-1 && len(s) <= n/k+2, "unexpected assignment imbalance")
	}
	popPhase(f, "spread", groups, cs, duration)
	popPhase(f, "hot", groups, cs, duration)
	// Exercise every originally verified socket once more before the uneven departure.
	chunks(n, 64, func(i int) {
		exchange(cs[i], []byte{byte(i), byte(i >> 8), 42}, make([]byte, 3))
	})
	fmt.Println("RECHECK", n)
	if k > 1 {
		var keep, leaving []net.Conn
		for j, ids := range groups {
			for t, i := range ids {
				if j == 0 || t%4 == 0 {
					keep = append(keep, cs[i])
				} else {
					leaving = append(leaving, cs[i])
				}
			}
		}
		chunks(len(leaving), 128, func(i int) { fin(leaving[i]) })
		cs = keep
		time.Sleep(time.Second)
		snap(f, "uneven")
		chunks(len(cs), 32, func(i int) { exchange(cs[i], []byte{76}, make([]byte, 1)) })
	}
	close10(f, cs)
	snap(f, "drain")
	f.done()
}
