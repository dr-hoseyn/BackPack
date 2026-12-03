//go:build linux

package network

import (
	"errors"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	utls "github.com/refraction-networking/utls"
	"golang.org/x/sys/unix"
)

func TestWSMuxRTTSampleIgnoresLossRecovery(t *testing.T) {
	var sample wsMuxRTTSample
	now := time.Now()
	info := unix.TCPInfo{Rtt: 40_000}
	if got := sample.observe(&info, now); got != 40*time.Millisecond {
		t.Fatalf("healthy RTT = %s", got)
	}
	info.Rtt, info.Total_retrans = 120_000, 1
	if got := sample.observe(&info, now); got != 0 {
		t.Fatalf("RTT after retransmission = %s", got)
	}
	now = now.Add(500 * time.Millisecond)
	if got := sample.observe(&info, now); got != 0 {
		t.Fatalf("RTT during cooldown = %s", got)
	}
	now = now.Add(time.Second)
	info.Rtt = 80_000
	if got := sample.observe(&info, now); got != 80*time.Millisecond {
		t.Fatalf("RTT after cooldown = %s", got)
	}
	info.Retransmits, info.Unacked = 1, 1
	if got := sample.observe(&info, now); got != 0 {
		t.Fatalf("RTT on a stalled socket = %s", got)
	}
}

func TestTCPFWDNUM3QueueLimitPreservesTheSocketSendBuffer(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	conn, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	peer := <-accepted
	defer peer.Close()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var before, after, limit int
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		before, optionErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	}); err != nil || optionErr != nil {
		t.Fatalf("read socket buffer: %v, %v", err, optionErr)
	}
	limitTCPMuxBacklog(conn)
	if err := raw.Control(func(fd uintptr) {
		limit, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
		after, _ = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	}); err != nil {
		t.Fatal(err)
	}
	if errors.Is(optionErr, unix.ENOPROTOOPT) || errors.Is(optionErr, unix.EOPNOTSUPP) {
		t.Skip("kernel does not support TCP_NOTSENT_LOWAT")
	}
	if optionErr != nil || limit != 512<<10 {
		t.Fatalf("unsent queue limit = %d, %v", limit, optionErr)
	}
	if after < before {
		t.Fatalf("queue tuning shrank the send buffer: %d -> %d", before, after)
	}
}

func TestTCPMuxPressureAccountsForQueuedDataAndRTTInflation(t *testing.T) {
	for _, tc := range []struct {
		name string
		info unix.TCPInfo
		want time.Duration
	}{
		{"idle", unix.TCPInfo{}, 0},
		{"unacknowledged stream open after RTO", unix.TCPInfo{Unacked: 1, Retransmits: 1, Rtt: 100_000, Min_rtt: 100_000}, time.Second},
		{"recovered retransmission", unix.TCPInfo{Retransmits: 1}, 0},
		{"queued data", unix.TCPInfo{Notsent_bytes: 100_000, Delivery_rate: 1_000_000}, 100 * time.Millisecond},
		{"stale delayed ACK", unix.TCPInfo{Rtt: 80_000, Min_rtt: 30_000}, 0},
		{"slower acknowledgements with a backlog", unix.TCPInfo{Rtt: 80_000, Min_rtt: 30_000, Notsent_bytes: 10_000, Delivery_rate: 1_000_000}, 60 * time.Millisecond},
		{"slow measured link", unix.TCPInfo{Rtt: 100_000, Min_rtt: 100_000, Snd_cwnd: 1000, Snd_mss: 1000, Notsent_bytes: 900_000, Delivery_rate: 1_000_000}, 900 * time.Millisecond},
		{"shrinking receiver window", unix.TCPInfo{Rtt: 100_000, Min_rtt: 100_000, Snd_wnd: 10_000, Notsent_bytes: 20_000, Delivery_rate: 1_000_000}, 200 * time.Millisecond},
		{"closed receiver window", unix.TCPInfo{Probes: 1, Rtt: 100_000, Min_rtt: 100_000, Notsent_bytes: 20_000, Delivery_rate: 1_000_000}, time.Second},
		{"window estimate", unix.TCPInfo{Rtt: 100_000, Min_rtt: 100_000, Snd_cwnd: 10, Snd_mss: 1000, Notsent_bytes: 20_000}, 200 * time.Millisecond},
		{"bounded slow socket", unix.TCPInfo{Notsent_bytes: ^uint32(0), Delivery_rate: 1}, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tcpMuxQueueDelay(&tc.info); got != tc.want {
				t.Fatalf("queue delay = %s, want %s", got, tc.want)
			}
		})
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if pressure := TCPMuxPressure(a)(); pressure != 0 {
		t.Fatalf("a connection without TCP information had pressure %d", pressure)
	}
}

func TestTCPMuxPressureQueueReserveScalesWithinBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		info unix.TCPInfo
		want int
	}{
		{"unknown path", unix.TCPInfo{}, 512 << 10},
		{"low bandwidth", unix.TCPInfo{Pacing_rate: 1_000_000, Min_rtt: 100_000}, 512 << 10},
		{"wide high RTT pipe", unix.TCPInfo{Pacing_rate: 80_000_000, Min_rtt: 100_000}, 1 << 20},
		{"bounded fast path", unix.TCPInfo{Pacing_rate: 1_000_000_000, Min_rtt: 100_000}, 2 << 20},
		{"unavailable pacing rate", unix.TCPInfo{Pacing_rate: ^uint64(0), Min_rtt: 100_000}, 512 << 10},
		{"unavailable minimum RTT", unix.TCPInfo{Pacing_rate: 80_000_000, Min_rtt: ^uint32(0)}, 512 << 10},
		{"large counters", unix.TCPInfo{Pacing_rate: ^uint64(0) - 1, Min_rtt: ^uint32(0) - 1}, 2 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tcpMuxQueueReserve(&tc.info); got != tc.want {
				t.Fatalf("queue reserve = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestWSMuxPressureConfirmsOutstandingFastRetransmissionWithoutBacklog(t *testing.T) {
	now := time.Now()
	for _, info := range []unix.TCPInfo{
		{Unacked: 4, Lost: 1},
		{Unacked: 4, Ca_state: tcpCARecovery, Retrans: 1},
	} {
		var recovery wsMuxLossRecovery
		if pressure, queued := recovery.pressure(&info, now); pressure != 0 || queued {
			t.Fatalf("first recovery sample changed the route: pressure %d, queued %t", pressure, queued)
		}
		if pressure, queued := recovery.pressure(&info, now.Add(50*time.Millisecond)); pressure != 1 || queued {
			t.Fatalf("persistent fast recovery should be a weak signal: pressure %d, queued %t", pressure, queued)
		}
		if pressure, _ := tcpMuxPressureFromInfo(&info, false); pressure != 0 {
			t.Fatalf("TCP Forward changed its queue estimate: %d", pressure)
		}
		backlog := unix.TCPInfo{Unacked: 4, Lost: 1, Notsent_bytes: 100_000, Delivery_rate: 1_000_000}
		backlogPressure, _ := tcpMuxPressureFromInfo(&backlog, true)
		if pressure, queued := recovery.pressure(&backlog, now.Add(100*time.Millisecond)); pressure != backlogPressure || !queued {
			t.Fatalf("fast recovery displaced measured backlog: pressure %d, queued %t", pressure, queued)
		}
		next := now.Add(time.Second)
		if pressure, _ := recovery.pressure(&info, next); pressure != 0 {
			t.Fatalf("old observation confirmed a new burst of loss: %d", pressure)
		}
		recovered := unix.TCPInfo{Unacked: 4, Total_retrans: 20}
		if pressure, queued := recovery.pressure(&recovered, next.Add(50*time.Millisecond)); pressure != 0 || queued {
			t.Fatalf("past retransmissions penalized a recovered socket: pressure %d, queued %t", pressure, queued)
		}
		if pressure, _ := recovery.pressure(&info, next.Add(100*time.Millisecond)); pressure != 0 {
			t.Fatalf("recovered socket retained its prior recovery sample: %d", pressure)
		}
	}
}

func TestWSMuxPressureIgnoresRetransOutsideFastRecovery(t *testing.T) {
	now := time.Now()
	var recovery wsMuxLossRecovery
	info := unix.TCPInfo{Unacked: 4, Retrans: 1, Ca_state: tcpCARecovery}
	recovery.pressure(&info, now)
	info.Ca_state = 0 // TCP_CA_Open
	if pressure, queued := recovery.pressure(&info, now.Add(50*time.Millisecond)); pressure != 0 || queued {
		t.Fatalf("outstanding retransmit outside fast recovery: pressure %d, queued %t", pressure, queued)
	}
	info.Ca_state = tcpCARecovery
	if pressure, _ := recovery.pressure(&info, now.Add(100*time.Millisecond)); pressure != 0 {
		t.Fatalf("return to fast recovery reused an earlier sample: pressure %d", pressure)
	}
}

func TestWSMuxPressureDistinguishesModerateQueueDelayOnHighRTTPath(t *testing.T) {
	info := unix.TCPInfo{Rtt: 80_000, Min_rtt: 80_000, Delivery_rate: 2_000_000, Notsent_bytes: 64 << 10}
	var recovery wsMuxLossRecovery
	now := time.Now()
	if got, queued := recovery.pressure(&info, now); got != 3 || !queued {
		t.Fatalf("WSSMux pressure = %d, queued = %t with 32 ms of queued data", got, queued)
	}
	if got, queued := tcpMuxPressureFromInfo(&info, false); got != 0 || !queued {
		t.Fatalf("TCP Forward pressure = %d, queued = %t with the same queue", got, queued)
	}
	info.Notsent_bytes = 16 << 10
	info.Delivery_rate = 800_000
	if got, queued := recovery.pressure(&info, now); got != 0 || !queued {
		t.Fatalf("small send queue changed WSSMux pressure = %d, queued = %t", got, queued)
	}
	info.Notsent_bytes = 64 << 10
	info.Rtt, info.Min_rtt = 10_000, 10_000
	if got, _ := recovery.pressure(&info, now); got != 16 {
		t.Fatalf("low-RTT WSSMux pressure lost resolution = %d", got)
	}
}

func TestTCPMuxPressureKeepsWarmCapacityThroughOrdinaryRTTJitter(t *testing.T) {
	info := unix.TCPInfo{Rtt: 100_000, Min_rtt: 100_000, Delivery_rate: 1_000_000}
	info.Notsent_bytes = 50_000
	if got, _ := tcpMuxPressureFromInfo(&info, false); got >= 16 {
		t.Fatalf("one ordinary RTT sent work onto a cold spare: %d", got)
	}
	info.Notsent_bytes = 900_000
	if got, _ := tcpMuxPressureFromInfo(&info, false); got <= 16 {
		t.Fatalf("sustained backlog could not yield to a spare: %d", got)
	}
	info.Rtt, info.Min_rtt = 500_000, 500_000
	if got, _ := tcpMuxPressureFromInfo(&info, false); got <= 16 {
		t.Fatalf("a high-RTT carrier could never yield to a spare: %d", got)
	}
}

func TestWSMuxTCPSnapshotFindsTheSocketUnderClientUpgradeAndTLS(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	conn, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	tlsConn := utls.UClient(conn, &utls.Config{}, utls.HelloChrome_133)
	// As on the dialer side, the upgrade wrapper sits outside the TLS socket.
	upgrade := muxUpgradeStream(tlsConn).(*muxUpgradeConn)
	defer upgrade.releaseReader()
	if sample := SampleMuxTCP(upgrade); !sample.Available || sample.RTTUS == 0 {
		t.Fatalf("missing TCP snapshot through client wrappers: %+v", sample)
	}
}

func BenchmarkMuxPressureSampling(b *testing.B) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer listener.Close()
	conn, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	peer, err := listener.Accept()
	if err != nil {
		b.Fatal(err)
	}
	defer peer.Close()

	b.Run("TCP_INFO", func(b *testing.B) {
		pressure := muxPressure(conn, 0)
		b.ReportAllocs()
		for b.Loop() {
			pressure()
		}
	})
	b.Run("Cached", func(b *testing.B) {
		pressure := muxPressure(conn, time.Hour)
		b.ReportAllocs()
		for b.Loop() {
			pressure()
		}
	})
}

type countedMuxSocket struct {
	*net.TCPConn
	handles int
}

func (c *countedMuxSocket) SyscallConn() (syscall.RawConn, error) {
	c.handles++
	return c.TCPConn.SyscallConn()
}

func TestWSMuxPressureReusesTheTCPHandleAndToleratesClose(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	conn, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	peer, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	socket := &countedMuxSocket{TCPConn: conn}
	if err := conn.SetWriteBuffer(32 << 10); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	// The peer never reads, so a large write fills the send queue.
	if _, err := conn.Write(make([]byte, 4<<20)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected the send queue to fill: %v", err)
	}
	sample := newTCPMuxPressureReader(socket, nil)
	if sample == nil {
		t.Fatal("missing TCP pressure reader")
	}
	if _, queued := sample(); !queued {
		t.Fatal("TCP_INFO did not report the queued write")
	}
	pressure := muxPressureSampler(sample, 0)
	var samples sync.WaitGroup
	for range 8 {
		samples.Go(func() {
			for range 32 {
				pressure()
			}
		})
	}
	_ = conn.Close()
	samples.Wait()
	if got := pressure(); got != 0 {
		t.Fatalf("closed socket still reports pressure %d", got)
	}
	if got, queued := sample(); got != 0 || queued {
		t.Fatalf("closed socket retained its TCP_INFO sample: pressure %d, queued %t", got, queued)
	}
	if socket.handles != 1 {
		t.Fatalf("created %d raw handles, want one per carrier", socket.handles)
	}
}
