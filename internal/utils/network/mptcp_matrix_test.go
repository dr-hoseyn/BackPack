package network

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
	"golang.org/x/time/rate"
)

var matrixNetwork comparisonListener

// Explicit opt-in. Raw modes need one physical socket pair per worker.
// Use separate processes per mode for meaningful heap and CPU results.
func TestMPTCPTransportMatrix(t *testing.T) {
	if os.Getenv("BP_MATRIX") != "1" {
		t.Skip("set BP_MATRIX=1")
	}
	n, e := strconv.Atoi(os.Getenv("BP_MUX_STREAMS"))
	if e != nil || n < 1 || n > 50000 {
		t.Fatal("expected 1..50000 workers")
	}
	duration, e := time.ParseDuration(os.Getenv("BP_MUX_DURATION"))
	if e != nil || duration <= 0 || duration > 48*time.Hour {
		t.Fatal("invalid duration")
	}
	target, e := strconv.Atoi(os.Getenv("BP_MBPS"))
	if e != nil || target < 0 || target > 100000 {
		t.Fatal("invalid Mbps, 0 means uncapped")
	}
	workload := os.Getenv("BP_WORKLOAD")
	switch workload {
	case "echo", "mixed", "bulk", "silent":
	default:
		t.Fatal("unknown workload")
	}
	for _, mode := range []string{"wssmux", "tcp-tls", "mptcp-tls", "mptcpmux"} {
		t.Run(mode, func(t *testing.T) {
			listen := func(t *testing.T, multi bool) (net.Listener, string) {
				if os.Getenv("BP_MUX_PATHS") == "1" {
					if matrixNetwork == nil {
						t.Fatal("requires Linux")
					}
					return matrixNetwork(t, multi)
				}
				var lc net.ListenConfig
				lc.SetMultipathTCP(multi)
				l, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				return l, l.Addr().String()
			}
			var open func() (net.Conn, net.Conn)
			switch mode {
			case "wssmux", "mptcpmux":
				a, b := comparisonPair(t, mode, listen)
				t.Cleanup(func() { a.Close(); b.Close() })
				open = func() (net.Conn, net.Conn) {
					x, err := a.OpenStream()
					if err != nil {
						t.Fatal(err)
					}
					// WSSMux coalesces the open with the first announcement.
					if _, err = x.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
					y, err := b.AcceptStream()
					if err != nil {
						t.Fatal(err)
					}
					var marker [1]byte
					if _, err = io.ReadFull(y, marker[:]); err != nil || marker[0] != 1 {
						t.Fatal("missing stream marker", err)
					}
					return x, y
				}
			default:
				multi := mode == "mptcp-tls"
				cert, key := writeTestPair(t, t.TempDir())
				var l net.Listener
				var addr string
				count := 0
				open = func() (net.Conn, net.Conn) {
					// Shard destinations to allow more pairs than ephemeral ports.
					if count%10000 == 0 {
						l, addr = listen(t, multi)
						listener := l
						t.Cleanup(func() { listener.Close() })
					}
					count++
					return comparisonWire(t, l, addr, multi, cert, key)
				}
			}
			var limiter *rate.Limiter
			if target > 0 {
				limiter = rate.NewLimiter(rate.Limit(int64(target)*125000), 32768)
			}
			type result struct {
				count, bytes int64
				samples      []time.Duration
			}
			results := make([]result, n)
			var ready, workers sync.WaitGroup
			ready.Add(n)
			start := make(chan struct{})
			var end time.Time
			// Complete setup before starting workers so a setup failure cannot
			// strand workers behind the barrier.
			pairs := make([][2]net.Conn, n)
			for i := range pairs {
				x, y := open()
				pairs[i] = [2]net.Conn{x, y}
				t.Cleanup(func() { x.Close(); y.Close() })
			}
			if os.Getenv("BP_MUX_PATHS") == "1" && (mode == "mptcpmux" || mode == "mptcp-tls") {
				until := time.Now().Add(8 * time.Second)
				for {
					snapshot := mptcpmux.Snapshot()
					ok := snapshot.Active >= 2 && snapshot.Unknown == 0
					for _, s := range snapshot.Sockets {
						if len(s.Subflows) < 2 {
							ok = false
							break
						}
					}
					if ok {
						break
					}
					if time.Now().After(until) {
						t.Fatal("two established subflows required on every MPTCP socket")
					}
					time.Sleep(100 * time.Millisecond)
				}
			}
			for i, pair := range pairs {
				size := 64
				if workload == "bulk" || workload == "mixed" && i%8 == 0 {
					size = 16384
				}
				x, y := pair[0], pair[1]
				workers.Go(func() {
					defer y.Close()
					buf := make([]byte, size)
					for {
						if _, err := io.ReadFull(y, buf); err != nil {
							return
						}
						if _, err := y.Write(buf); err != nil {
							return
						}
					}
				})
				workers.Go(func() {
					defer x.Close()
					payload, reply := make([]byte, size), make([]byte, size)
					copy(payload, fmt.Sprintf("%08d", i))
					ring := make([]time.Duration, max(4, 65536/n))
					r := &results[i]
					ready.Done()
					<-start
					if workload == "silent" {
						time.Sleep(time.Until(end))
					}
					for time.Now().Before(end) || r.count == 0 {
						if limiter != nil {
							if err := limiter.WaitN(t.Context(), 2*size); err != nil {
								t.Error(err)
								return
							}
						}
						at := time.Now()
						x.SetDeadline(at.Add(30 * time.Second))
						if _, err := x.Write(payload); err != nil {
							t.Error(err)
							return
						}
						if _, err := io.ReadFull(x, reply); err != nil || !bytes.Equal(payload, reply) {
							t.Errorf("worker %d echo failed: %v", i, err)
							return
						}
						ring[r.count%int64(len(ring))] = time.Since(at)
						r.count++
						r.bytes += int64(size) * 2
					}
					r.samples = ring
					if r.count < int64(len(ring)) {
						r.samples = ring[:r.count]
					}
				})
			}
			ready.Wait()
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			cpu := mptcpmux.Snapshot().CPUSeconds
			now := time.Now()
			end = now.Add(duration)
			close(start)
			time.Sleep(duration / 2)
			g := runtime.NumGoroutine()
			fds, _ := os.ReadDir("/proc/self/fd")
			snap := mptcpmux.Snapshot()
			var retrans, reordered, queued uint64
			for _, s := range snap.Sockets {
				for _, p := range s.Subflows {
					retrans += uint64(p.Retrans)
					reordered += uint64(p.Reordered)
					queued += uint64(p.Queue)
				}
			}
			workers.Wait()
			seconds := time.Since(now).Seconds()
			runtime.ReadMemStats(&after)
			cpu = mptcpmux.Snapshot().CPUSeconds - cpu
			var total, count int64
			var lat []time.Duration
			for _, r := range results {
				if r.count == 0 {
					t.Fatal("no progress")
				}
				count += r.count
				total += r.bytes
				lat = append(lat, r.samples...)
			}
			slices.Sort(lat)
			gib := float64(total) / (1 << 30)
			gbps := float64(total) * 8 / 1e9 / seconds
			t.Logf("workers=%d workload=%s target_Mbps=%d seconds=%.3f Mbps=%.3f ops=%d cpu_s/GiB=%.3f cores/Gbps=%.3f heap_B/worker=%d allocs/s=%.2f goroutines=%d fd=%d p50=%s p95=%s p99=%s mid_mptcp_retrans=%d mid_reordered=%d mid_queue_B=%d", n, workload, target, seconds, 1000*gbps, count, cpu/gib, cpu/seconds/gbps, before.HeapAlloc/uint64(n), float64(after.Mallocs-before.Mallocs)/seconds, g, len(fds), lat[len(lat)/2], lat[len(lat)*95/100], lat[len(lat)*99/100], retrans, reordered, queued)
		})
	}
}
