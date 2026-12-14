package network

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

// Reuse a single verified TLS carrier with bounded, continuously active
// streams. Verify sequence, stream identity and both directions before
// counting each exchange. Open and log outside the timed interval.
func TestWSFanout(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" {
		t.Skip("requires isolated lab")
	}
	size, streams, rounds := 256, 64, 256
	if os.Getenv("WS_KIB") == "4" {
		size, streams, rounds = 4096, 32, 64
	}
	p := makeHybridPair(t, "original")
	defer p.close()
	auditPaths(t, p, false)
	start := make(chan struct{})
	var wg, ready sync.WaitGroup
	times := make([]int64, streams*rounds)
	for i := range streams {
		a, b := auditOpen(t, p)
		for _, c := range []net.Conn{a, b} {
			if err := c.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		ready.Add(2)
		worker := func(c net.Conn, initiator bool) {
			buf := make([]byte, size)
			want := make([]byte, size)
			binary.LittleEndian.PutUint64(want, uint64(i))
			ready.Done()
			<-start
			defer c.Close()
			for seq := range rounds {
				binary.LittleEndian.PutUint64(want[8:], uint64(seq))
				hash := sha256.Sum256(want)
				now := time.Now()
				if err := c.SetDeadline(now.Add(10 * time.Second)); err != nil {
					t.Error(err)
					return
				}
				if initiator {
					if n, err := c.Write(want); n != size || err != nil {
						t.Error(i, seq, n, err)
						return
					}
				}
				if n, err := io.ReadFull(c, buf); err != nil || sha256.Sum256(buf) != hash {
					t.Error(i, seq, n, err)
					return
				}
				if !initiator {
					if n, err := c.Write(buf); n != size || err != nil {
						t.Error(i, seq, n, err)
						return
					}
				} else {
					times[i*rounds+seq] = time.Since(now).Nanoseconds()
				}
			}
		}
		wg.Go(func() { worker(a, true) })
		wg.Go(func() { worker(b, false) })
	}
	ready.Wait()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	writes := procValue("/proc/self/io", "syscw")
	cpu := auditCPU(t)
	now := time.Now()
	close(start)
	wg.Wait()
	dt := time.Since(now)
	cpu = auditCPU(t) - cpu
	writes = procValue("/proc/self/io", "syscw") - writes
	runtime.ReadMemStats(&after)
	sorted := slices.Clone(times)
	slices.Sort(sorted)
	if sorted[0] == 0 {
		t.Error("missing receipt")
	}
	fmt.Println("FANOUT", streams, size, rounds)
	auditLog(t, map[string]any{"fanout": streams, "rounds": rounds, "size": size, "ns": dt.Nanoseconds(), "cpu_ns": cpu, "writes": writes, "allocs": after.Mallocs - before.Mallocs, "rss_kb": procValue("/proc/self/status", "VmRSS"), "verified": !t.Failed(), "latencies": times})
}
