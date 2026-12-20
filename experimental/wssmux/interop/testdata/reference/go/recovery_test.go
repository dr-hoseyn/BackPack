package network

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

func s2Until(t *testing.T, what string, fn func() bool) {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(until) {
			t.Fatalf("timeout: %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
func s2Empty(t *testing.T, p auditPair) {
	t.Helper()
	s2Until(t, "live registries and receive credit", func() bool {
		if p.a.IsClosed() || p.b.IsClosed() {
			t.Fatal("carrier closed before cleanup check")
		}
		a, _ := p.a.ReceiveBufferUsage()
		b, _ := p.b.ReceiveBufferUsage()
		return p.a.NumStreams() == 0 && p.b.NumStreams() == 0 && a == 0 && b == 0
	})
}
func s2End(t *testing.T, p auditPair) {
	s2Empty(t, p)
	p.a.CloseAsync()
	p.b.CloseAsync()
	for _, ch := range []<-chan struct{}{p.a.WireClosed(), p.b.WireClosed()} {
		select {
		case <-ch:
		case <-time.After(4 * time.Second):
			t.Fatal("wire shutdown timeout")
		}
	}
}

// Record each release separately. The release barrier only opens after every
// unread stream has spent the entire initial peer grant less its one-byte marker.
type s2Epoch struct {
	Streams, MiB, Queued, LeftToSend int
	ReleaseToDrainedNs               int64
	Sent, RTT, Due                   []int64
}

func s2Release(t *testing.T, p auditPair, n, mib, probes int) s2Epoch {
	t.Helper()
	fast := p.open(t)
	slow := make([]auditStream, n)
	tx, rx := make([][]byte, n), make([][]byte, n)
	start := make(chan struct{})
	ready := make(chan struct{}, n)
	finished := make(chan error, 2*n)
	for i := range slow {
		slow[i] = p.open(t)
		tx[i] = make([]byte, (mib<<20)/n)
		rx[i] = make([]byte, len(tx[i]))
		auditFill(tx[i], i+17)
		go func() { finished <- auditSend(slow[i].a, tx[i]) }()
		go func() { ready <- struct{}{}; <-start; _, err := io.ReadFull(slow[i].b, rx[i]); finished <- err }()
	}
	for range n {
		<-ready
	}
	goal := n * (262144 - 1)
	s2Until(t, "exact initial credit saturation", func() bool {
		used, _ := p.b.ReceiveBufferUsage()
		if used > goal {
			t.Fatal("credit overrun", used)
		}
		return used == goal
	})
	auditCheck(t, fast.echo(201))
	time.Sleep(250 * time.Millisecond)
	select {
	case err := <-finished:
		t.Fatalf("premature writer completion %v", err)
	default:
	}
	queued, _ := p.b.ReceiveBufferUsage()
	if queued != goal {
		t.Fatal("unstable queue", queued)
	}
	e := s2Epoch{Streams: n, MiB: mib, Queued: queued, LeftToSend: (mib << 20) - queued, Sent: make([]int64, probes), RTT: make([]int64, probes), Due: make([]int64, probes)}
	var mu sync.Mutex
	rawClock := newAuditClock()
	now := func() time.Duration { mu.Lock(); defer mu.Unlock(); return rawClock() }
	end := make(chan time.Duration, 1)
	errs := make(chan error, 1)
	go func() {
		for range 2 * n {
			if err := <-finished; err != nil {
				errs <- err
				return
			}
		}
		end <- now()
	}()
	release := now()
	close(start)
	for i := range probes {
		due := release + time.Duration(i)*500*time.Microsecond
		if d := due - now(); d > 0 {
			time.Sleep(d)
		}
		begin := now()
		auditCheck(t, fast.echo(i))
		at := now()
		if at <= begin || begin < release {
			t.Fatal("clock anomaly")
		}
		e.Sent[i] = (begin - release).Nanoseconds()
		e.RTT[i] = (at - begin).Nanoseconds()
		e.Due[i] = (at - due).Nanoseconds()
	}
	select {
	case done := <-end:
		e.ReleaseToDrainedNs = (done - release).Nanoseconds()
	case err := <-errs:
		t.Fatal(err)
	case <-time.After(8 * time.Second):
		t.Fatal("blocked recovery")
	}
	for i, s := range slow {
		if !bytes.Equal(tx[i], rx[i]) {
			t.Fatal("recovery byte mismatch", i)
		}
		s.close()
	}
	auditCheck(t, fast.echo(200))
	fast.close()
	s2Empty(t, p)
	return e
}
func TestS2Recovery(t *testing.T) {
	p := auditCarrier(t, 2)
	for _, n := range []int{1, 4, 4, 1} {
		s2Release(t, p, n, 4, 32)
	}
	s2End(t, p)
}
func TestS2Trial(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("S2_STREAMS"))
	m, _ := strconv.Atoi(os.Getenv("S2_MIB"))
	if (n != 1 && n != 4) || (m != 4 && m != 32) {
		t.Fatal("invalid fixed workload")
	}
	p := auditCarrier(t, 2)
	for i := range 56 {
		r := s2Release(t, p, n, m, 200)
		raw, err := json.Marshal(r)
		auditCheck(t, err)
		fmt.Printf("S2E %d %s\n", i, raw)
	}
	s2End(t, p)
}
