package network

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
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
	"github.com/xtaci/smux"
)

// Measure the carrier and smux, excluding reverse pairing, TLS setup and
// backend sockets. All modes run the same number of echo workers.
func comparisonPair(t *testing.T, mode string, listen comparisonListener) (*smux.Session, *smux.Session) {
	t.Helper()
	a, b, _ := comparisonPairWithSocket(t, mode, listen)
	return a, b
}
func comparisonPairWithSocket(t *testing.T, mode string, listen comparisonListener) (*smux.Session, *smux.Session, *net.TCPConn) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	settings := MuxSettings{MaxFrameSize: hybridFrameSize(t), MaxReceiveBuffer: 32 << 20, MaxStreamBuffer: 1 << 20}
	if mode == "wssmux" {
		l, addr := listen(t, false)
		server, client, _ := announcementPairOn(t, true, true, l, addr)
		cfg := WSMuxSessionConfig(2, settings, true)
		a, err := NewWatchedWSMuxSession(WSMuxAnnouncementStream(server), server.NetConn(), cfg, smux.Client, nil)
		check(err)
		b, err := NewWatchedWSMuxSession(WSMuxStream(client), client.NetConn(), cfg, smux.Server, nil)
		check(err)
		return a, b, nil
	}
	multi := mode == "mptcpmux" || mode == "mptcp-original"
	l, addr := listen(t, multi)
	// Keep the listener for MP_JOIN handshakes arriving after the initial
	// connection. With nonzero RTT these can arrive after this helper returns.
	t.Cleanup(func() { l.Close() })
	cert, key := writeTestPair(t, t.TempDir())
	server, client, raw := comparisonWireWithSocket(t, l, addr, multi, cert, key)
	cfg := SmuxConfig(2, settings)
	if mode == "mptcpmux" || mode == "tcp-tuned" {
		cfg = SecureMuxConfig(settings)
	}
	a, err := NewWatchedMuxSession(server, cfg, smux.Client)
	check(err)
	b, err := NewWatchedMuxSession(client, cfg, smux.Server)
	check(err)
	if multi {
		mptcpmux.TrackSession(server, a)
		mptcpmux.TrackSession(client, b)
	}
	return a, b, raw
}

type comparisonListener func(*testing.T, bool) (net.Listener, string)

func TestMuxCarrierComparison(t *testing.T) {
	compareCarriers(t, func(t *testing.T, multi bool) (net.Listener, string) {
		var lc net.ListenConfig
		lc.SetMultipathTCP(multi)
		l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l, l.Addr().String()
	})
}

func compareCarriers(t *testing.T, listen comparisonListener) {
	if os.Getenv("BP_MUX_STREAMS") == "" {
		t.Skip("opt in with BP_MUX_STREAMS")
	}
	n, err := strconv.Atoi(os.Getenv("BP_MUX_STREAMS"))
	if err != nil || n < 1 || n > 50000 {
		t.Fatal("expected 1..50000 streams")
	}
	duration, err := time.ParseDuration(os.Getenv("BP_MUX_DURATION"))
	if err != nil || duration <= 0 {
		t.Fatal("set BP_MUX_DURATION")
	}
	size := 64
	if v := os.Getenv("BP_MUX_SIZE"); v != "" {
		size, err = strconv.Atoi(v)
		if err != nil || size < 8 || size > 262144 {
			t.Fatal("expected 8..262144 bytes")
		}
	}
	churn := os.Getenv("BP_MUX_CHURN") == "1"
	modes := []string{"wssmux", "tcp-tls", "mptcpmux"}
	if os.Getenv("BP_MUX_PATHS") == "1" {
		modes = []string{"wssmux", "tcp-tls", "tcp-tuned", "mptcpmux"}
	} else if os.Getenv("BP_MUX_AB") == "1" {
		modes = []string{"mptcp-original", "mptcpmux", "tcp-tls", "tcp-tuned", "wssmux"}
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			a, b := comparisonPair(t, mode, listen)
			var echo sync.WaitGroup
			echo.Go(func() {
				for {
					s, err := b.AcceptStream()
					if err != nil {
						return
					}
					echo.Go(func() {
						defer s.Close()
						buf := make([]byte, size)
						for {
							if _, err := io.ReadFull(s, buf); err != nil {
								return
							}
							if _, err := s.Write(buf); err != nil {
								return
							}
						}
					})
				}
			})
			defer func() { a.Close(); b.Close(); echo.Wait() }()
			var ready, workers sync.WaitGroup
			ready.Add(n)
			start := make(chan struct{})
			var end time.Time
			// Bound latency storage independently of workload duration and rate.
			results := make([]int64, n)
			samples := make([][]time.Duration, n)
			for i := range n {
				workers.Go(func() {
					payload := make([]byte, size)
					copy(payload, fmt.Sprintf("%08d", i))
					reply := make([]byte, size)
					s, err := a.OpenStream()
					ready.Done()
					if err != nil {
						t.Error(err)
						return
					}
					defer func() {
						if s != nil {
							s.Close()
						}
					}()
					ring := make([]time.Duration, max(4, 65536/n))
					<-start
					var ops int64
					for time.Now().Before(end) {
						at := time.Now()
						if s == nil {
							s, err = a.OpenStream()
							if err != nil {
								t.Error(err)
								return
							}
						}
						s.SetDeadline(at.Add(60 * time.Second))
						if _, err = s.Write(payload); err != nil {
							t.Error(err)
							return
						}
						if _, err = io.ReadFull(s, reply); err != nil || !bytes.Equal(payload, reply) {
							t.Errorf("stream %d echo: %v", i, err)
							return
						}
						if churn {
							s.Close()
							s = nil
						}
						ring[ops%int64(len(ring))] = time.Since(at)
						ops++
					}
					results[i] = ops
					samples[i] = ring[:min(int(ops), len(ring))]
				})
			}
			ready.Wait()
			if os.Getenv("BP_MUX_PATHS") == "1" && mode == "mptcpmux" {
				for until := time.Now().Add(8 * time.Second); ; {
					ss := mptcpmux.Snapshot()
					if len(ss.Sockets) == 2 && len(ss.Sockets[0].Subflows) >= 2 && len(ss.Sockets[1].Subflows) >= 2 {
						break
					}
					if time.Now().After(until) {
						t.Errorf("second subflow unavailable: %+v", ss)
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			cpu := mptcpmux.Snapshot().CPUSeconds
			now := time.Now()
			end = now.Add(duration)
			close(start)
			time.Sleep(duration / 2)
			fds, _ := os.ReadDir("/proc/self/fd")
			g := runtime.NumGoroutine()
			snapshot := mptcpmux.Snapshot()
			workers.Wait()
			seconds := time.Since(now).Seconds()
			cpu = mptcpmux.Snapshot().CPUSeconds - cpu
			runtime.ReadMemStats(&after)
			var total int64
			for _, count := range results {
				if count == 0 {
					t.Fatal("starved stream")
				}
				total += count
			}
			lat := slices.Concat(samples...)
			slices.Sort(lat)
			gb := float64(total) * float64(size) * 2 / 1e9
			t.Logf("streams=%d duration=%.3fs ops=%d Mbps=%.2f cpu_s=%.3f cpu_s/GB=%.3f heap_MiB=%.2f allocs/op=%.2f goroutines=%d fd=%d p50=%s p95=%s p99=%s sockets=%+v", n, seconds, total, gb*8000/seconds, cpu, cpu/gb, float64(after.HeapAlloc)/(1<<20), float64(after.Mallocs-before.Mallocs)/float64(total), g, len(fds), lat[len(lat)/2], lat[len(lat)*95/100], lat[len(lat)*99/100], snapshot.Sockets)
		})
	}
}

func hybridFrameSize(t *testing.T) int {
	t.Helper()
	v := os.Getenv("HY_FRAME_SIZE")
	if v == "" {
		return 16384
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 65535 {
		t.Fatalf("invalid HY_FRAME_SIZE %q", v)
	}
	return n
}

func comparisonWire(t *testing.T, l net.Listener, addr string, multi bool, cert, key string) (net.Conn, net.Conn) {
	t.Helper()
	server, client, _ := comparisonWireWithSocket(t, l, addr, multi, cert, key)
	return server, client
}
func comparisonWireWithSocket(t *testing.T, l net.Listener, addr string, multi bool, cert, key string) (net.Conn, net.Conn, *net.TCPConn) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	var d net.Dialer
	d.SetMultipathTCP(multi)
	client, err := d.DialContext(t.Context(), "tcp", addr)
	check(err)
	raw := client.(*net.TCPConn)
	server, err := l.Accept()
	check(err)
	done := make(chan error, 1)
	if multi {
		s, err := mptcpmux.Server(cert, key)
		check(err)
		c, err := mptcpmux.Client("", "nothing.invalid", cert, 5*time.Second)
		check(err)
		go func() {
			var e error
			server, e = s.Wrap(t.Context(), server)
			done <- e
		}()
		client, err = c.Wrap(t.Context(), client)
		check(err)
		check(<-done)
	} else {
		pair, err := tls.LoadX509KeyPair(cert, key)
		check(err)
		roots := x509.NewCertPool()
		leaf, err := x509.ParseCertificate(pair.Certificate[0])
		check(err)
		roots.AddCert(leaf)
		s := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13})
		c := tls.Client(client, &tls.Config{ServerName: "nothing.invalid", RootCAs: roots, MinVersion: tls.VersionTLS13})
		go func() { done <- s.HandshakeContext(t.Context()) }()
		check(c.HandshakeContext(t.Context()))
		check(<-done)
		server, client = s, c
	}

	return server, client, raw
}
