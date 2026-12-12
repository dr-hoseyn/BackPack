package e2e

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMuxRelayQuality exercises both relays and the scheduler, not just smux.
func TestMuxRelayQuality(t *testing.T) {
	if os.Getenv("BP_MUX_QUALITY") != "1" {
		t.Skip("opt-in relay comparison")
	}
	mode := os.Getenv("BP_MUX_MODE")
	backend := startEchoBackend(t)
	port, entry := freePort(t), freePort(t)
	srv := baseServerConfig(mode, port, entry, backend.addr, "quality-token-123456789012345")
	cli := baseClientConfig(mode, fmt.Sprintf("127.0.0.1:%d", port), srv.Token, nil)
	srv.TLSCertFile, srv.TLSKeyFile = testCert(t)
	cli.WSSCAFile = srv.TLSCertFile
	cli.ConnectionPool = 4
	srv.MuxCon = 16
	tun := runPair(t, srv, cli, entry, port)
	if err := tun.waitReady(20 * time.Second); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	var wg sync.WaitGroup
	var count atomic.Int64
	probe := randomPayload(t, 64)
	bulk := randomPayload(t, 64<<10)
	start := time.Now()
	end := start.Add(8 * time.Second)
	for range 8 {
		wg.Go(func() {
			conn, err := net.DialTimeout("tcp", tun.Entry, 3*time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			conn.SetDeadline(end.Add(3 * time.Second))
			buf := make([]byte, len(bulk))
			for time.Now().Before(end) {
				if _, err := conn.Write(bulk); err != nil {
					t.Error(err)
					return
				}
				if _, err := io.ReadFull(conn, buf); err != nil {
					t.Error(err)
					return
				}
				if !bytes.Equal(buf, bulk) {
					t.Error("corrupted echo")
					return
				}
				count.Add(int64(len(buf)))
			}
		})
	}
	var times []time.Duration
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		now := time.Now()
		if !now.Before(end) {
			break
		}
		if err := tun.roundTrip(probe); err != nil {
			t.Error(err)
			break
		}
		times = append(times, time.Since(now))
	}
	wg.Wait()
	elapsed := time.Since(start)
	if len(times) == 0 || count.Load() == 0 {
		t.Fatal("no samples")
	}
	slices.Sort(times)
	us := func(p int) int64 { return times[(len(times)*p+99)/100-1].Microseconds() }
	t.Logf("QUALITY mode=%s Mbps=%.1f probes=%d p50_us=%d p95_us=%d p99_us=%d", mode, float64(count.Load())*8/elapsed.Seconds()/1e6, len(times), us(50), us(95), us(99))
}
