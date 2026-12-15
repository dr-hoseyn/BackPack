package network

import (
	"context"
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

	"github.com/shirou/gopsutil/v4/process"
	"github.com/xtaci/smux"
)

var newAuditClock = func() func() time.Duration {
	origin := time.Now()
	return func() time.Duration { return time.Since(origin) }
}

// Opt-in transport measurements. Each pair uses real WS, TLS and TCP, with
// both endpoints and the integrity checks in this process.
type auditPair struct {
	a, b *smux.Session
	wire *wsTLSRecordConn
}
type auditStream struct{ a, b *smux.Stream }

func auditCheck(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func auditCarrier(t *testing.T, version int) auditPair {
	t.Helper()
	addr := "127.0.0.1:0"
	if os.Getenv("BP_AUDIT_SHAPED") == "1" {
		addr = "127.0.0.2:0" // distinct source for directional netem rules
	}
	cfg := WSMuxSessionConfig(version, MuxSettings{}, true)
	if os.Getenv("BP_AUDIT_UNALIGNED") == "1" {
		cfg.MaxFrameSize = 32768
	}
	cfg.KeepAliveDisabled = true
	return auditCarrierWithConfig(t, addr, cfg)
}

// Share the production TCP record wrappers across the latency, throughput
// and stalled-reader measurements. Plain httptest TLS bypasses gathering.
func auditCarrierWithConfig(t testing.TB, addr string, cfg *smux.Config) auditPair {
	t.Helper()
	l, err := net.Listen("tcp4", addr)
	auditCheck(t, err)
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return lanRecordDial(c), nil
	}
	server, client, raw := announcementPairWithDial(t, true, true, WSSMuxLANListener(l), l.Addr().String(), dial)
	if recordLayer(server.NetConn()) == nil || recordLayer(client.NetConn()) == nil {
		t.Fatal("missing WSSMux record layer")
	}
	a, err := NewWatchedWSMuxSession(WSMuxAnnouncementStream(server), server.NetConn(), cfg, smux.Client, nil)
	auditCheck(t, err)
	t.Cleanup(func() { a.Close() })
	b, err := NewWatchedWSMuxSession(WSMuxStream(client), client.NetConn(), cfg, smux.Server, nil)
	auditCheck(t, err)
	t.Cleanup(func() { b.Close() })
	return auditPair{a, b, raw}
}
func (p auditPair) open(t *testing.T) auditStream {
	t.Helper()
	a, err := p.a.OpenStream()
	auditCheck(t, err)
	marker := [1]byte{13}
	auditCheck(t, auditSend(a, marker[:]))
	b, err := p.b.AcceptStream()
	auditCheck(t, err)
	var got [1]byte
	_, err = io.ReadFull(b, got[:])
	auditCheck(t, err)
	if got != marker || a.ID() != b.ID() {
		t.Fatal("stream pairing")
	}
	return auditStream{a, b}
}
func (s auditStream) close() { s.a.Close(); s.b.Close() }

func TestWSSMuxCancelledAnnouncement(t *testing.T) {
	t.Setenv("BP_WSSMUX_BATCH", "")
	for _, v := range []int{1, 2} {
		t.Run(fmt.Sprint(v), func(t *testing.T) {
			p := auditCarrier(t, v)
			live := p.open(t)
			deadline := time.Now().Add(5 * time.Second)
			auditCheck(t, live.a.SetDeadline(deadline))
			auditCheck(t, live.b.SetDeadline(deadline))
			auditCheck(t, p.b.SetDeadline(deadline))
			// A stalled reverse open lost ownership to another carrier.
			// Sibling data and FIN must pass while the target is unknown.
			orphan, err := p.a.OpenStream()
			auditCheck(t, err)
			auditCheck(t, live.echo(42))
			auditCheck(t, live.a.CloseWrite())
			if _, err := live.b.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("sibling FIN: %v", err)
			}
			live.close()
			auditCheck(t, orphan.Close())
			// An orphan SYN would be accepted first and yield EOF here.
			next := p.open(t)
			defer next.close()
			auditCheck(t, next.echo(43))
		})
	}
}

func auditSend(w io.Writer, b []byte) error {
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}
func auditFill(buf []byte, id int) {
	for i := range buf {
		buf[i] = byte(31*i + id)
	}
}
func (s auditStream) echo(seq int) error {
	var tx, rx [64]byte
	auditFill(tx[:], seq)
	binary.LittleEndian.PutUint64(tx[:], uint64(seq))
	want := sha256.Sum256(tx[:])
	for _, ends := range [2]auditStream{s, {s.b, s.a}} {
		if err := auditSend(ends.a, tx[:]); err != nil {
			return err
		}
		if _, err := io.ReadFull(ends.b, rx[:]); err != nil {
			return err
		}
		if sha256.Sum256(rx[:]) != want {
			return fmt.Errorf("probe %d digest mismatch", seq)
		}
	}
	return nil
}

type auditStats struct {
	at                               time.Time
	cpu                              float64
	heap, rss, alloc, objects, calls uint64
	threads, fd                      int
}

func auditSnap(t *testing.T) auditStats {
	t.Helper()
	p, err := process.NewProcess(int32(os.Getpid()))
	auditCheck(t, err)
	tm, err := p.Times()
	auditCheck(t, err)
	m, err := p.MemoryInfo()
	auditCheck(t, err)
	fd, err := p.NumFDs()
	auditCheck(t, err)
	ioStat, err := p.IOCounters()
	auditCheck(t, err)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return auditStats{time.Now(), tm.User + tm.System, mem.HeapAlloc, m.RSS, mem.TotalAlloc, mem.Mallocs, ioStat.ReadCount + ioStat.WriteCount, runtime.NumGoroutine(), int(fd)}
}
func (a auditStats) log(t *testing.T, name string) {
	t.Logf("RES name=%s heap=%d rss=%d goroutines=%d fd_or_handles=%d", name, a.heap, a.rss, a.threads, a.fd)
}
func auditReport(t *testing.T, start, end auditStats, bytes, ops int64, lat []time.Duration, records int64) {
	slices.Sort(lat)
	if lat[0] < 0 {
		t.Fatal("clock adjustment during measurement")
	}
	pct := func(n int) float64 { return float64(lat[(len(lat)*n-1)/100]) / 1e6 }
	seconds := end.at.Sub(start.at).Seconds()
	gib := float64(bytes) / (1 << 30)
	t.Logf("SUMMARY seconds=%.6f bytes=%d ops=%d cpu_s=%.6f cpu_gib=%.4f aggregate_MiBs=%.3f p50_ms=%.5f p95_ms=%.5f p99_ms=%.5f B_op=%.3f alloc_op=%.4f io_gib=%.0f server_records=%d",
		seconds, bytes, ops, end.cpu-start.cpu, (end.cpu-start.cpu)/gib, 1024*gib/seconds, pct(50), pct(95), pct(99), float64(end.alloc-start.alloc)/float64(ops), float64(end.objects-start.objects)/float64(ops), float64(end.calls-start.calls)/gib, records)
	end.log(t, "end")
}

// Concurrent senders and receivers on both ends. Match each received block
// to the worker, direction and sequence, including the final block.
func auditDuplex(t *testing.T, p auditPair, workers, size, rounds, probes int) {
	type flow struct {
		src, dst *smux.Stream
		tx, rx   []byte
		latency  []time.Duration
		first    time.Duration
		elapsed  time.Duration
	}
	flows := make([]flow, 2*workers)
	for i := range workers {
		s := p.open(t)
		defer s.close()
		for k, ends := range [2]auditStream{s, {s.b, s.a}} {
			id := 2*i + k
			f := &flows[id]
			f.src, f.dst = ends.a, ends.b
			f.tx, f.rx = make([]byte, size), make([]byte, size)
			auditFill(f.tx, id)
			f.latency = make([]time.Duration, rounds)
		}
	}
	var probe auditStream
	if probes > 0 {
		probe = p.open(t)
		defer probe.close()
	}
	sample := make([]time.Duration, probes)
	probeStart := make([]time.Duration, probes)
	probeEnd := make([]time.Duration, probes)
	gate := make(chan struct{})
	var wg, ready sync.WaitGroup
	ready.Add(2 * len(flows))
	var epoch time.Time
	for id := range flows {
		f := &flows[id]
		wg.Go(func() {
			ready.Done()
			<-gate
			for j := range rounds {
				binary.LittleEndian.PutUint64(f.tx, uint64(j))
				if err := auditSend(f.src, f.tx); err != nil {
					t.Error(err)
					return
				}
			}
		})
		wg.Go(func() {
			clock := newAuditClock()
			want := make([]byte, size)
			auditFill(want, id)
			ready.Done()
			<-gate
			for j := range rounds {
				at := clock()
				if _, err := io.ReadFull(f.dst, f.rx); err != nil {
					t.Error(err)
					return
				}
				f.latency[j] = clock() - at
				if j == 0 && probes > 0 {
					f.first = time.Since(epoch)
				}
				binary.LittleEndian.PutUint64(want, uint64(j))
				if sha256.Sum256(f.rx) != sha256.Sum256(want) {
					t.Errorf("flow %d block %d digest", id, j)
					return
				}
			}
			f.elapsed = time.Since(epoch)
		})
	}
	if probes > 0 {
		ready.Add(1)
		wg.Go(func() {
			clock := newAuditClock()
			ready.Done()
			<-gate
			for i := range probes {
				probeStart[i] = time.Since(epoch)
				at := clock()
				if err := probe.echo(i); err != nil {
					t.Error(err)
					return
				}
				sample[i] = clock() - at
				probeEnd[i] = time.Since(epoch)
			}
		})
	}
	ready.Wait()
	records := p.wire.records.Load()
	start := auditSnap(t)
	epoch = time.Now()
	close(gate)
	wg.Wait()
	end := auditSnap(t)
	if t.Failed() {
		return
	}
	if probes > 0 {
		// Exclude startup and the quiet tail after any bulk flow finishes.
		// Preserve the original all-probe distribution for comparisons.
		var first time.Duration
		last := flows[0].elapsed
		for _, f := range flows {
			first = max(first, f.first)
			if f.elapsed < last {
				last = f.elapsed
			}
		}
		var active []time.Duration
		for i, d := range sample {
			if probeStart[i] >= first && probeEnd[i] < last {
				active = append(active, d)
			}
		}
		if len(active) == 0 {
			t.Fatal("no probes overlapped all bulk flows")
		}
		slices.Sort(active)
		t.Logf("OVERLAP active=%d active99_ms=%.5f", len(active), float64(active[(len(active)*99-1)/100])/1e6)
	}
	var sum, squares float64
	var dir [2]time.Duration
	for i, f := range flows {
		dir[i%2] = max(dir[i%2], f.elapsed)
		speed := 1 / f.elapsed.Seconds()
		sum += speed
		squares += speed * speed
		if probes == 0 {
			sample = append(sample, f.latency...)
		}
	}
	mib := float64(workers*rounds*size) / (1 << 20)
	t.Logf("FLOWS down_MiBs=%.3f up_MiBs=%.3f jain=%.5f probes=%d", mib/dir[0].Seconds(), mib/dir[1].Seconds(), sum*sum/(float64(len(flows))*squares), probes)
	auditReport(t, start, end, int64(len(flows)*rounds*size+128*probes), int64(len(flows)*rounds+probes), sample, p.wire.records.Load()-records)
}

func TestWSSMuxAudit(t *testing.T) {
	if os.Getenv("BP_WSSMUX_AUDIT") != "1" {
		t.Skip("opt-in measurement")
	}
	for _, size := range []int{64, 256 << 10} {
		for _, workers := range []int{1, 4, 8} {
			t.Run(fmt.Sprintf("duplex-%d-%d", size, workers), func(t *testing.T) {
				rounds := max(32, 256/workers)
				if size == 64 {
					rounds = 16384 / workers
				}
				auditDuplex(t, auditCarrier(t, 2), workers, size, rounds, 0)
			})
		}
	}
	t.Run("mixed", func(t *testing.T) { auditDuplex(t, auditCarrier(t, 2), 4, 256<<10, 96, 512) })
	t.Run("sustained", func(t *testing.T) { auditDuplex(t, auditCarrier(t, 2), 4, 256<<10, 384, 512) })
	t.Run("shared8", func(t *testing.T) { auditDuplex(t, auditCarrier(t, 2), 8, 256<<10, 192, 512) })
	t.Run("bulk8", func(t *testing.T) { auditDuplex(t, auditCarrier(t, 2), 8, 256<<10, 192, 0) })
	t.Run("churn", func(t *testing.T) {
		p := auditCarrier(t, 2)
		const n = 2048
		lat := make([]time.Duration, n)
		records := p.wire.records.Load()
		start := auditSnap(t)
		clock := newAuditClock()
		for i := range n {
			at := clock()
			s := p.open(t)
			auditCheck(t, s.echo(i))
			s.close()
			lat[i] = clock() - at
		}
		auditReport(t, start, auditSnap(t), n*128, n, lat, p.wire.records.Load()-records)
	})
	t.Run("idle", func(t *testing.T) {
		p := auditCarrier(t, 2)
		snap := func(name string) { runtime.GC(); auditSnap(t).log(t, name) }
		snap("initial")
		var users []auditStream
		for i := range 1024 {
			s := p.open(t)
			auditCheck(t, s.echo(i))
			users = append(users, s)
		}
		snap("idle")
		for j := range 6 {
			time.Sleep(100 * time.Millisecond)
			for i := j; i < len(users); i += 16 {
				auditCheck(t, users[i].echo(i+j))
			}
			snap(fmt.Sprint("window", j))
		}
		for _, s := range users {
			s.close()
		}
		users = nil
		p.a.Close()
		p.b.Close()
		<-p.a.WireClosed()
		<-p.b.WireClosed()
		snap("closed")
	})
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("shaped-v%d", version), func(t *testing.T) {
			p := auditCarrier(t, version)
			auditDuplex(t, p, 1, 16<<10, 8, 0)
		})
	}
}
