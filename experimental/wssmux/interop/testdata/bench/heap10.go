package main

import (
	"bytes"
	"fmt"
	"net"
	"runtime"
	"time"
)

func init() {
	for _, rev := range []bool{false, true} {
		key := "alloc"
		if rev {
			key += "r"
		}
		commands[key] = func() {
			for _, arm := range []bool{rev, !rev} {
				systemArm = arm
				heap10()
				runtime.GC()
			}
		}
	}
}
func heap10() {
	budget = 200 * time.Second
	holding = true
	f := pair(25000, 4)
	defer f.dispose()
	origin = time.Now()
	fmt.Println("ALLOC", systemArm)
	pairStart(f)
	snap(f, "start")
	var cs []net.Conn
	for _, n := range []int{1000, 5000, 10000, 25000} {
		start := len(cs)
		cs = append(cs, make([]net.Conn, n-start)...)
		chunks(n-start, 32, func(j int) {
			i := start + j
			cs[i] = connect10(f, i)
			if i%500 == 0 {
				need(health() > 170*1024, "allocator run memory margin")
			}
		})
		need(f.active.Load() == int64(n), "cohort mismatch")
		time.Sleep(time.Second)
		snap(f, fmt.Sprint("n", n))
	}
	for cycle := range 2 {
		// Identical 128-stream round trips with fixed work independent of completion speed.
		pre := [][]int64{tick(f.server), tick(f.client)}
		t := time.Now()
		parallel(128, func(i int) {
			c := cs[i]
			x := bytes.Repeat([]byte{byte(i + 1)}, 32768)
			r := make([]byte, len(x))
			for range 64 {
				exchange(c, x, r)
			}
		})
		ns := time.Since(t).Nanoseconds()
		result("ALLOCLOAD", map[string]any{"Cycle": cycle, "Pre": pre, "Post": [][]int64{tick(f.server), tick(f.client)}, "Ns": ns, "Bytes": 2 * 128 * 32768 * 64})
		snap(f, fmt.Sprint("load", cycle))
		chunks(2500, 128, func(i int) { fin(cs[i]) })
		t = time.Now()
		timings := make([]int64, 2500)
		chunks(2500, 128, func(i int) {
			cs[i] = connect10(f, i)
			timings[i] = time.Since(t).Nanoseconds()
		})
		result("CHURN", timings)
		need(f.active.Load() == 25000, "churn population")
		snap(f, fmt.Sprint("churn", cycle))
		time.Sleep(4 * time.Second)
		snap(f, fmt.Sprint("quiet", cycle))
	}
	close10(f, cs)
	snap(f, "drain")
	time.Sleep(15 * time.Second)
	snap(f, "idle")
	cs = open10(f, 10000)
	snap(f, "reuse")
	close10(f, cs)
	time.Sleep(time.Second * 10)
	snap(f, "idle2")
	f.done()
	fmt.Println("ALLOCOK", systemArm)
}
