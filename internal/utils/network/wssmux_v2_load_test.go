package network

import (
	"bytes"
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

// Run one named scenario per process with -timeout 60s. The same file
// can be copied to the parent revision for paired transport measurements.
func TestWSSMuxV2Load(t *testing.T) {
	if os.Getenv("BP_WSSMUX_V2_LOAD") != "1" {
		t.Skip("opt-in WSSMux v2 measurements")
	}
	t.Setenv("BP_WSSMUX_FAST_LAN", "")
	t.Setenv("BP_WSSMUX_BATCH", "")
	t.Run("A", func(t *testing.T) { measureTraffic(t, 0, 20*time.Second, false) })
	for _, n := range []int{1000, 5000, 10000} {
		t.Run(fmt.Sprintf("B%d", n), func(t *testing.T) { measureTraffic(t, n, 4*time.Second, false) })
	}
	t.Run("C", func(t *testing.T) { measureTraffic(t, 0, 6*time.Second, true) })
	t.Run("D", measureStall)
	t.Run("E", measureChurn)
	t.Run("F", func(t *testing.T) { measureTraffic(t, 10000, 15*time.Second, true) })
}

type loadUser struct {
	auditStream
	client, ingress *net.TCPConn
}

func (u *loadUser) transfer(tx, rx []byte) error {
	payload := tx
	if u.client != nil {
		if err := auditSend(u.client, tx); err != nil {
			return err
		}
		if _, err := io.ReadFull(u.ingress, rx); err != nil {
			return err
		}
		payload = rx
	}
	if err := auditSend(u.a, payload); err != nil {
		return err
	}
	if _, err := io.ReadFull(u.b, rx); err != nil {
		return err
	}
	if !bytes.Equal(tx, rx) {
		return fmt.Errorf("stream payload mismatch")
	}
	return nil
}

// Hold one TCP user and one stream per connection. Cycle through disjoint
// groups so that load generation itself has a fixed concurrency and memory cost.
func measureTraffic(t *testing.T, n int, duration time.Duration, mixed bool) {
	p := auditCarrier(t, 2)
	workers := 4
	if n > 0 {
		workers = 32
	}
	users := make([]loadUser, max(n, workers))
	if n > 0 {
		l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		auditCheck(t, err)
		defer l.Close()
		defer func() {
			for _, u := range users {
				if u.client != nil {
					u.client.SetLinger(0)
					u.client.Close()
				}
				if u.ingress != nil {
					u.ingress.Close()
				}
			}
		}()
		for i := range users {
			u := &users[i]
			u.client, err = net.DialTCP("tcp4", nil, l.Addr().(*net.TCPAddr))
			auditCheck(t, err)
			u.ingress, err = l.AcceptTCP()
			auditCheck(t, err)
		}
	}
	for i := range users {
		users[i].auditStream = p.open(t)
	}
	var probe auditStream
	if mixed {
		probe = p.open(t)
	}
	var wg sync.WaitGroup
	gate := make(chan struct{})
	counts := make([]int, workers)
	totals := make([]int64, workers)
	gaps := make([]time.Duration, workers)
	lat := make([]time.Duration, 0, 200000)
	var until time.Time
	for id := range workers {
		wg.Go(func() {
			tx, rx := make([]byte, 64<<10), make([]byte, 64<<10)
			auditFill(tx, id)
			<-gate
			prev := time.Now()
			for i := id; prev.Before(until); {
				size := len(tx)
				if n > 0 && (!mixed || i%16 != 0) {
					size = 64
				}
				binary.LittleEndian.PutUint64(tx, uint64(counts[id]))
				binary.LittleEndian.PutUint64(tx[8:], uint64(i))
				if err := users[i].transfer(tx[:size], rx[:size]); err != nil {
					t.Error(err)
					return
				}
				counts[id]++
				totals[id] += int64(size)
				now := time.Now()
				gaps[id] = max(gaps[id], now.Sub(prev))
				prev = now
				i += workers
				if i >= len(users) {
					i = id
				}
			}
		})
	}
	if mixed {
		wg.Go(func() {
			clock := newAuditClock()
			<-gate
			for i := 0; time.Now().Before(until); i++ {
				at := clock()
				if err := probe.echo(i); err != nil {
					t.Error(err)
					return
				}
				if len(lat) == cap(lat) {
					t.Error("probe sample limit")
					return
				}
				lat = append(lat, clock()-at)
			}
		})
	}
	runtime.GC()
	start := auditSnap(t)
	until = time.Now().Add(duration)
	close(gate)
	start.log(t, "ready")
	if n > 0 {
		for i := 1; time.Until(until) > time.Second; i++ {
			time.Sleep(time.Second)
			auditSnap(t).log(t, fmt.Sprintf("t%d", i))
		}
	}
	wg.Wait()
	end := auditSnap(t)
	seconds := end.at.Sub(start.at).Seconds()
	var total int64
	ops := 0
	for i, v := range counts {
		if v < (len(users)-1-i)/workers+1 || gaps[i] > 2*time.Second {
			t.Errorf("worker %d stalled: ops=%d gap=%v", i, v, gaps[i])
		}
		total += totals[i]
		ops += v
	}
	if p.a.NumStreams() != len(users)+min(1, len(lat)) || p.b.NumStreams() != p.a.NumStreams() {
		t.Fatal("stream lost")
	}
	if mixed {
		if len(lat) == 0 {
			t.Fatal("no probes")
		}
		slices.Sort(lat)
		pct := func(q int) float64 { return float64(lat[(len(lat)*q-1)/100]) / 1e6 }
		if lat[0] < 0 || lat[len(lat)-1] > 2*time.Second {
			t.Fatal("invalid probe clock or stalled probe")
		}
		t.Logf("PROBE count=%d MiBs=%.5f p50=%.5f p95=%.5f p99=%.5f max=%.5f", len(lat), float64(len(lat)*128)/seconds/(1<<20), pct(50), pct(95), pct(99), pct(100))
	}
	if n == 0 {
		for i, b := range totals {
			t.Logf("FLOW id=%d MiBs=%.3f", i, float64(b)/seconds/(1<<20))
		}
	}
	t.Logf("DATA users=%d seconds=%.4f ops=%d MiBs=%.3f cpu_pct=%.3f rss=%d goroutines=%d alloc_op=%.4f B_op=%.3f maxgap_ms=%.3f", n, seconds, ops, float64(total)/seconds/(1<<20), 100*(end.cpu-start.cpu)/seconds, end.rss, start.threads, float64(end.objects-start.objects)/float64(ops), float64(end.alloc-start.alloc)/float64(ops), float64(slices.Max(gaps))/1e6)
}

func measureStall(t *testing.T) {
	p := auditCarrier(t, 2)
	slow, fast := p.open(t), p.open(t)
	tx, rx := make([]byte, 20<<20), make([]byte, 20<<20)
	auditFill(tx, 17)
	runtime.GC()
	auditSnap(t).log(t, "start")
	done := make(chan error, 1)
	go func() { done <- auditSend(slow.a, tx) }()
	for i := range 5 {
		time.Sleep(100 * time.Millisecond)
		select {
		case err := <-done:
			t.Fatalf("premature completion %v", err)
		default:
		}
		used, limit := p.b.ReceiveBufferUsage()
		if used <= 0 || used > limit {
			t.Fatalf("queue %d/%d", used, limit)
		}
		t.Logf("STALL sample=%d used=%d limit=%d", i, used, limit)
		auditSnap(t).log(t, "stalled")
		auditCheck(t, fast.echo(i))
	}
	start := time.Now()
	_, err := io.ReadFull(slow.b, rx)
	auditCheck(t, err)
	auditCheck(t, <-done)
	if !bytes.Equal(tx, rx) {
		t.Fatal("recovery data mismatch")
	}
	auditCheck(t, fast.echo(99))
	used, _ := p.b.ReceiveBufferUsage()
	if used != 0 {
		t.Fatal("undrained bytes", used)
	}
	t.Logf("RECOVER seconds=%.5f used=%d", time.Since(start).Seconds(), used)
}

func measureChurn(t *testing.T) {
	p := auditCarrier(t, 2)
	runtime.GC()
	before := auditSnap(t)
	before.log(t, "start")
	records := p.wire.records.Load()
	for round := range 4 {
		for i := range 1024 {
			s := p.open(t)
			auditCheck(t, s.echo(i))
			s.close()
		}
		runtime.GC()
		auditSnap(t).log(t, fmt.Sprintf("round%d", round))
	}
	end := auditSnap(t)
	if p.a.NumStreams() != 0 || p.b.NumStreams() != 0 {
		t.Fatal("residual streams")
	}
	t.Logf("CHURN seconds=%.4f cpu_s=%.4f records=%d", end.at.Sub(before.at).Seconds(), end.cpu-before.cpu, p.wire.records.Load()-records)
	p.a.Close()
	p.b.Close()
	<-p.a.WireClosed()
	<-p.b.WireClosed()
	runtime.GC()
	auditSnap(t).log(t, "closed")
}
