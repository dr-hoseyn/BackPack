package e2e

import (
	"crypto/sha256"
	"encoding/binary"

	"io"
	"net"
	"os"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

// Exercise real relays, pool selection and replacement separately from the
// single-carrier transport measurements in internal/utils/network.
func TestWSSMuxAuditIsolation(t *testing.T) {
	if os.Getenv("BP_WSSMUX_AUDIT") != "1" {
		t.Skip("opt-in fault profile")
	}
	backend := startEchoBackend(t)
	port, entry := freePort(t), freePort(t)
	const token = "wssmux-audit-isolation-token-1234567"
	srv := baseServerConfig("wssmux", port, entry, backend.addr, token)
	path := newControlledPath(t, srv.BindAddr)
	cli := baseClientConfig("wssmux", path.addr, token, nil)
	srv.MuxVersion, cli.MuxVersion = 2, 2
	cli.ConnectionPool, cli.WSMuxMaxSessions = 2, 2
	tun := runPair(t, srv, cli, entry, port)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	waitWSSMuxRecoveryCondition(t, 5*time.Second, "two carriers and control", func() bool { return len(path.transferred()) == 3 })
	dial := func() net.Conn {
		c, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	victim := dial()
	payload := make([]byte, 128<<10)
	for i := range payload {
		payload[i] = byte(i * 31)
	}
	first := wssmuxEchoCarrier(t, path, victim, payload)
	other := dial()
	second := wssmuxEchoCarrier(t, path, other, payload)
	if first == second {
		t.Fatal("users share a carrier")
	}
	path.mu.Lock()
	slow, healthy := path.active[first], path.active[second]
	path.mu.Unlock()
	if slow == nil || healthy == nil {
		t.Fatal("lost carrier before test")
	}

	// Measure both directions of the surviving stream over fixed windows.
	window := func(base int) float64 {
		start := time.Now()
		for j := range 8 {
			binary.LittleEndian.PutUint64(payload, uint64(base+j))
			if err := wssmuxRecoveryEcho(other, payload); err != nil {
				t.Fatal(err)
			}
		}
		return float64(16*len(payload)) / (1 << 20) / time.Since(start).Seconds()
	}
	before := window(0)
	slow.pace.Store(rate.NewLimiter(256<<10, 64<<10))
	startSlow, startHealthy := slow.bytes.Load(), healthy.bytes.Load()
	blocked := make([]byte, 512<<10)
	for i := range blocked {
		blocked[i] = byte(i * 17)
	}
	if err := victim.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := victim.Write(blocked); err != nil || n != len(blocked) {
		t.Fatalf("victim write %d %v", n, err)
	}
	waitWSSMuxRecoveryCondition(t, 2*time.Second, "paced reply started", func() bool { return slow.bytes.Load() > startSlow })
	during := window(8)
	da, db := slow.bytes.Load()-startSlow, healthy.bytes.Load()-startHealthy
	if da >= int64(len(blocked)) {
		t.Fatal("paced transfer ended before cut")
	}
	cut := time.Now()
	slow.stop()
	after := window(16)
	waitWSSMuxRecoveryCondition(t, 5*time.Second, "replacement", func() bool {
		active := path.transferred()
		_, present := active[first]
		_, alive := active[second]
		return !present && alive && len(active) == 3
	})
	restored := time.Since(cut)
	// Partial replies must be exact prefixes and terminate. The lost stream
	// cannot migrate automatically.
	got := make([]byte, len(blocked))
	n, err := io.ReadFull(victim, got)
	if err == nil || sha256.Sum256(got[:n]) != sha256.Sum256(blocked[:n]) {
		t.Fatalf("invalid interrupted reply %d %v", n, err)
	}
	if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal("victim timed out instead of closing")
	}
	fresh := dial()
	if err := wssmuxRecoveryEcho(fresh, payload); err != nil {
		t.Fatalf("new stream: %v", err)
	}
	t.Logf("ISOLATION before_MiBs=%.3f paced_MiBs=%.3f postcut_MiBs=%.3f slow_wire=%d sibling_wire=%d victim_prefix=%d observed_pool_ms=%.2f", before, during, after, da, db, n, float64(restored)/1e6)
}
