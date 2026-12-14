package network

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
	"golang.org/x/sys/unix"
)

type auditReceipt struct {
	Written, Received, AckWritten, AckRead int
	StallUS                                int64
	AckTimeout                             bool
	// Times relative to the transaction start. A zero value means the
	// corresponding event was not observed.
	FirstPayloadUS, LastPayloadUS, WriteReturnUS, DigestSentUS, DigestReadUS int64
	WriteError, ReadError                                                    string
}

// One reader and one writer per endpoint. In duplex the digest must
// follow our own payload and wait for verification of the other half.
func auditEndpoint(c net.Conn, send, expected []byte, buf []byte, start time.Time) auditReceipt {
	var r auditReceipt
	ack := make(chan [32]byte, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		write := func(b []byte) int {
			n, e := c.Write(b)
			if n != len(b) && e == nil {
				e = io.ErrShortWrite
			}
			if e != nil {
				r.WriteError = e.Error()
			}
			return n
		}
		if send != nil {
			r.Written = write(send)
			r.WriteReturnUS = time.Since(start).Microseconds()
		}
		if expected != nil && r.WriteError == "" {
			if sum, ok := <-ack; ok {
				r.AckWritten = write(sum[:])
				if r.AckWritten == len(sum) && r.WriteError == "" {
					r.DigestSentUS = time.Since(start).Microseconds()
				}
			}
		}
	}()
	last := start
	read := func(b []byte, receipt bool) (int, error) {
		n := 0
		for n < len(b) {
			k, e := c.Read(b[n:])
			now := time.Now()
			r.StallUS = max(r.StallUS, now.Sub(last).Microseconds())
			last = now
			if k > 0 && !receipt {
				if n == 0 {
					r.FirstPayloadUS = now.Sub(start).Microseconds()
				}
				r.LastPayloadUS = now.Sub(start).Microseconds()
			}
			n += k
			if e != nil && n < len(b) {
				r.AckTimeout = receipt && os.IsTimeout(e)
				return n, e
			}
			if k == 0 {
				return n, io.ErrNoProgress
			}
		}
		return n, nil
	}
	var e error
	if expected != nil {
		r.Received, e = read(buf, false)
		if e == nil {
			sum := sha256.Sum256(buf)
			if sum != sha256.Sum256(expected) {
				e = fmt.Errorf("payload mismatch")
			} else {
				ack <- sum
			}
		}
		close(ack)
	}
	if e == nil && send != nil {
		var got [32]byte
		r.AckRead, e = read(got[:], true)
		if e == nil {
			r.DigestReadUS = time.Since(start).Microseconds()
		}
		if e == nil && got != sha256.Sum256(send) {
			e = fmt.Errorf("digest mismatch")
		}
	}
	if e != nil {
		r.ReadError = e.Error()
	}
	<-finished
	return r
}

func auditOpen(t *testing.T, p hybridPair) (net.Conn, net.Conn) {
	t.Helper()
	a, e := p.open()
	if e != nil {
		t.Fatal(e)
	}
	by := time.Now().Add(6 * time.Second)
	if e = a.SetDeadline(by); e != nil {
		t.Fatal(e)
	}
	if n, e := a.Write([]byte{20}); n != 1 || e != nil {
		t.Fatal(n, e)
	}
	b, e := p.accept()
	if e != nil {
		t.Fatal(e)
	}
	if e = b.SetDeadline(by); e != nil {
		t.Fatal(e)
	}
	var tag [1]byte
	if _, e = io.ReadFull(b, tag[:]); e != nil || tag[0] != 20 {
		t.Fatal(tag, e)
	}
	return a, b
}

func auditLog(t *testing.T, v any) {
	b, e := json.Marshal(v)
	if e != nil {
		t.Fatal(e)
	}
	fmt.Printf("AUDIT %s\n", b)
}

func auditCPU(t *testing.T) int64 {
	var u unix.Rusage
	if e := unix.Getrusage(unix.RUSAGE_SELF, &u); e != nil {
		t.Fatal(e)
	}
	return u.Utime.Nano() + u.Stime.Nano()
}

func auditPaths(t *testing.T, p hybridPair, strict bool) []mptcpmux.Path {
	multi, e := p.carrier.MultipathTCP()
	if e != nil || multi != strict {
		t.Fatalf("multipath=%t want=%t err=%v", multi, strict, e)
	}
	if !strict {
		return nil
	}
	paths, e := mptcpmux.Inspect(p.carrier)
	if e != nil || len(paths) == 0 {
		t.Fatal(paths, e)
	}
	return paths
}

// All test arms use a single persistent verified TLS carrier. A digest
// failure poisons that stream. Never resume parsing it after a timeout.
func TestTransportAudit(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_AUDIT_MATRIX") != "1" {
		t.Skip("requires tools/hybrid/transport_audit.sh")
	}
	mode := os.Getenv("HY_MODE")
	strict := mode == "hybrid" || mode == "hybrid-old"
	p := makeHybridPair(t, mode)
	defer p.close()
	paths := auditPaths(t, p, strict)
	if os.Getenv("HY_ECHO") != "" {
		auditEcho(t, p, os.Getenv("HY_ECHO") == "dual")
		auditPaths(t, p, strict)
		return
	}
	if strict && len(paths) != 1 {
		t.Fatal(paths)
	}
	if count := os.Getenv("HY_HOLD"); count != "" {
		n, e := strconv.Atoi(count)
		if e != nil || n <= 0 || n > 25000 {
			t.Fatal(count)
		}
		auditHold(t, p, n)
		auditPaths(t, p, strict)
		return
	}
	rnd := rand.New(rand.NewSource(317))
	directions := []string{"download", "upload", "duplex"}
	if os.Getenv("HY_DIAG") == "first" {
		directions = []string{"upload", "download", "duplex"}
	}
	for _, dir := range directions {
		for _, size := range []int{16384, 32768, 65536, 262144, 1048576} {
			if os.Getenv("HY_HIGH_RTT") == "1" && (dir == "duplex" || size != 65536 && size != 1048576) {
				continue
			}
			a, b := auditOpen(t, p)
			var down, up []byte
			if dir != "upload" {
				down = make([]byte, size)
				rnd.Read(down)
			}
			if dir != "download" {
				up = make([]byte, size)
				rnd.Read(up)
			}
			dstA, dstB := make([]byte, len(up)), make([]byte, len(down))
			before := hybridSnapshot()
			paths = auditPaths(t, p, strict)
			var m0, m1 runtime.MemStats
			runtime.ReadMemStats(&m0)
			cpu := auditCPU(t)
			start := time.Now()
			for _, c := range []net.Conn{a, b} {
				if e := c.SetDeadline(start.Add(10 * time.Second)); e != nil {
					t.Fatal(e)
				}
			}
			var stop func() ([]deliveryPoint, error)
			if os.Getenv("HY_DIAG") != "" && dir == "upload" {
				stop = traceUpload(p.carrier, strict)
			}
			peer := make(chan auditReceipt, 1)
			go func() { peer <- auditEndpoint(b, up, down, dstB, start) }()
			ra := auditEndpoint(a, down, up, dstA, start)
			rb := <-peer
			dt := time.Since(start)
			cpu = auditCPU(t) - cpu
			runtime.ReadMemStats(&m1)
			if stop != nil {
				points, err := stop()
				if err != nil {
					t.Fatal(err)
				}
				auditLog(t, map[string]any{"trace": points, "size": size})
			}
			if os.Getenv("HY_AUTO_PAIR") == "bulk-bbr" {
				want := "cubic"
				if dir != "download" {
					want = "bbr"
				}
				cc := labCongestion(p.carrier)
				t.Logf("after %s/%d client congestion=%s", dir, size, cc)
				if cc != want {
					t.Errorf("want %s, got %s", want, cc)
				}
			}
			after := hybridSnapshot()
			fds, e := os.ReadDir("/proc/self/fd")
			if e != nil {
				t.Fatal(e)
			}
			ok := func(r auditReceipt, send, recv []byte) bool {
				return r.WriteError == "" && r.ReadError == "" && r.Written == len(send) && r.Received == len(recv) &&
					(send == nil || r.AckRead == 32) && (recv == nil || r.AckWritten == 32)
			}
			verified := ok(ra, down, up) && ok(rb, up, down) && dt <= 10*time.Second
			end := paths
			if strict {
				end, e = mptcpmux.Inspect(p.carrier)
			}
			key := "Tcp:RetransSegs"
			ret0, k0 := before[key]
			ret1, k1 := after[key]
			auditLog(t, map[string]any{
				"dir": dir, "size": size, "server": ra, "client": rb, "ns": dt.Nanoseconds(),
				"cpu_ns": cpu, "heap": m1.HeapAlloc, "rss_kb": procValue("/proc/self/status", "VmRSS"),
				"allocs": m1.Mallocs - m0.Mallocs, "gc": m1.NumGC - m0.NumGC, "fds": len(fds),
				"goroutines": runtime.NumGoroutine(), "retrans": ret1 - ret0,
				"timeouts": after["TcpExt:TCPTimeouts"] - before["TcpExt:TCPTimeouts"],
				"probes":   after["TcpExt:TCPLossProbes"] - before["TcpExt:TCPLossProbes"],
				"paths":    paths, "end_paths": end, "verified": verified})
			if !verified || e != nil || !k0 || !k1 || strict && len(end) != 1 {
				t.Errorf("%s/%d verified=%t counters=%v/%v paths=%v err=%v", dir, size, verified, k0, k1, end, e)
			}
			a.Close()
			b.Close()
		}
	}
}

// Keep both stream handles live through the barrier. Bound work in
// flight independently of the number of open streams.
func auditHold(t *testing.T, p hybridPair, n int) {
	handles := make([][2]net.Conn, n)
	start := time.Now()
	cpu := auditCPU(t)
	var m0, m runtime.MemStats
	runtime.ReadMemStats(&m0)
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, 64)
	for i := range handles {
		a, b := auditOpen(t, p)
		handles[i] = [2]net.Conn{a, b}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			payload := sha256.Sum256([]byte(strconv.Itoa(i)))
			var buf [32]byte
			done := make(chan auditReceipt, 1)
			go func() { done <- auditEndpoint(b, nil, payload[:], buf[:], time.Now()) }()
			x := auditEndpoint(a, payload[:], nil, nil, time.Now())
			y := <-done
			if x.AckRead != 32 || y.AckWritten != 32 || x.ReadError != "" || y.ReadError != "" || x.WriteError != "" || y.WriteError != "" {
				t.Errorf("stream %d %+v %+v", i, x, y)
			}
		})
	}
	wg.Wait()
	dt := time.Since(start)
	cpu = auditCPU(t) - cpu
	runtime.ReadMemStats(&m)
	fds, e := os.ReadDir("/proc/self/fd")
	if e != nil || p.live() != n {
		t.Fatal(p.live(), n, e)
	}
	auditLog(t, map[string]any{"hold": n, "live": p.live(), "ns": dt.Nanoseconds(),
		"cpu_ns": cpu, "heap": m.HeapAlloc, "rss_kb": procValue("/proc/self/status", "VmRSS"), "allocs": m.Mallocs - m0.Mallocs, "gc": m.NumGC - m0.NumGC, "fds": len(fds),
		"goroutines": runtime.NumGoroutine(), "verified": !t.Failed()})
	runtime.KeepAlive(handles)
}

// Prove that a stream kept idle across a long series of verified echo
// transactions can still make progress. In the two-link test, also
// blackhole one egress, withdraw its endpoint and rejoin on the same socket.
func auditEcho(t *testing.T, p hybridPair, dual bool) {
	a, b := auditOpen(t, p)
	idle, peer := auditOpen(t, p)
	defer a.Close()
	defer b.Close()
	defer idle.Close()
	defer peer.Close()
	cmd := func(args ...string) {
		if out, e := exec.Command("ip", args...).CombinedOutput(); e != nil {
			t.Fatalf("%v: %s %v", args, out, e)
		}
	}
	paths := func(n int) {
		state := auditPaths(t, p, true)
		until := time.NewTimer(5 * time.Second)
		tick := time.NewTicker(25 * time.Millisecond)
		defer until.Stop()
		defer tick.Stop()
		for len(state) != n {
			select {
			case <-until.C:
				t.Fatalf("expected %d, got %v", n, state)
			case <-tick.C:
				state = auditPaths(t, p, true)
			}
		}
		auditLog(t, map[string]any{"phase_paths": state})
	}
	if dual {
		paths(2)
	}
	size, rounds := 256<<10, 160
	if os.Getenv("HY_ECHO") == "tail" {
		size, rounds = 16<<10, 1024
	}
	data := make([]byte, size)
	got := make([]byte, len(data))
	reply := make([]byte, len(data))
	rnd := rand.New(rand.NewSource(317))
	exchange := func(c, d net.Conn, seq int) {
		rnd.Read(data)
		want := sha256.Sum256(data)
		start := time.Now()
		for _, s := range []net.Conn{c, d} {
			if e := s.SetDeadline(start.Add(10 * time.Second)); e != nil {
				t.Fatal(e)
			}
		}
		done := make(chan error, 1)
		go func() {
			_, e := io.ReadFull(d, got)
			if e == nil && sha256.Sum256(got) != want {
				e = fmt.Errorf("echo input mismatch")
			}
			if e == nil {
				n, err := d.Write(got)
				e = err
				if n != len(got) && e == nil {
					e = io.ErrShortWrite
				}
			}
			done <- e
		}()
		n, e := c.Write(data)
		if e == nil && n != len(data) {
			e = io.ErrShortWrite
		}
		if e == nil {
			_, e = io.ReadFull(c, reply)
		}
		other := <-done
		elapsed := time.Since(start)
		ok := e == nil && other == nil && sha256.Sum256(reply) == want && elapsed <= 10*time.Second
		auditLog(t, map[string]any{"echo": seq, "ns": elapsed.Nanoseconds(), "verified": ok})
		if !ok {
			t.Fatalf("round %d: sender %v receiver %v", seq, e, other)
		}
	}
	for i := range rounds {
		if dual {
			switch i {
			case 32:
				cmd("netns", "exec", "bpserver", "tc", "qdisc", "replace", "dev", "s2", "root", "netem", "loss", "100%")
			case 64:
				cmd("-n", "bpserver", "mptcp", "endpoint", "flush")
			case 95:
				paths(1)
			case 96:
				cmd("netns", "exec", "bpserver", "tc", "qdisc", "replace", "dev", "s2", "root", "netem", "delay", "10ms", "rate", "60mbit")
				cmd("-n", "bpserver", "mptcp", "endpoint", "add", "10.222.0.2", "dev", "s2", "id", "2", "signal")
				paths(2)
			}
		}
		exchange(a, b, i)
	}
	exchange(idle, peer, rounds)
	if dual {
		paths(2)
	}
}
