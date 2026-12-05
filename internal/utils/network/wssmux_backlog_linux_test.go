//go:build linux

package network

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
	"golang.org/x/sys/unix"
)

type wssMuxProbeSocket struct {
	*net.TCPConn
	probes atomic.Int32
}

func (c *wssMuxProbeSocket) SyscallConn() (syscall.RawConn, error) {
	raw, err := c.TCPConn.SyscallConn()
	return wssMuxProbeRawConn{RawConn: raw, probes: &c.probes}, err
}

type wssMuxProbeRawConn struct {
	syscall.RawConn
	probes *atomic.Int32
}

func (c wssMuxProbeRawConn) Control(f func(uintptr)) error {
	c.probes.Add(1)
	return c.RawConn.Control(f)
}

func TestWSMuxBacklogDefersSocketProbesUntilData(t *testing.T) {
	t.Setenv(wssMuxBacklogEnv, "1")
	for _, tt := range []struct {
		name   string
		framed bool
	}{
		{name: "binary WebSocket", framed: true},
		{name: "legacy raw TLS"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server, peer, raw := announcementPair(t, true, tt.framed)
			sock := &wssMuxProbeSocket{TCPConn: raw.Conn.(*net.TCPConn)}
			if setTCPMuxBacklog(sock.TCPConn, 512<<10) == nil {
				t.Skip("TCP_NOTSENT_LOWAT is unavailable")
			}
			cfg := smux.DefaultConfig()
			cfg.KeepAliveDisabled = true
			var writer io.Writer
			sender, err := NewWatchedWSMuxSession(WSMuxStream(server), sock, cfg, func(w io.ReadWriteCloser, cfg *smux.Config) (*smux.Session, error) {
				writer = w
				return smux.Client(w, cfg)
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer sender.Close()
			if got := sock.probes.Load(); got != 0 {
				t.Fatalf("new carrier made %d tuner probes", got)
			}
			receiver, err := smux.Server(WSMuxStream(peer), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer receiver.Close()
			// Write a heartbeat before smux's sender has any pending work.
			nop := announcementHeader(1, 3, 0, 0)
			if _, err := writer.Write(nop); err != nil {
				t.Fatal(err)
			}
			out, err := sender.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			if got := sock.probes.Load(); got != 0 {
				t.Fatalf("heartbeat and stream open made %d tuner probes", got)
			}
			in, err := receiver.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := out.Write([]byte("ping")); err != nil {
				t.Fatal(err)
			}
			if got := sock.probes.Load(); got != 2 {
				t.Fatalf("first data made %d tuner probes, want option and telemetry reads", got)
			}
			_ = in.SetReadDeadline(time.Now().Add(time.Second))
			var payload [4]byte
			if _, err := io.ReadFull(in, payload[:]); err != nil || string(payload[:]) != "ping" {
				t.Fatalf("received %q, error %v", payload, err)
			}
		})
	}
}

func TestWSMuxBacklogSharesOnlyFreshTCPInfoWithAdmission(t *testing.T) {
	t.Setenv(wssMuxBacklogEnv, "1")
	conn, _ := muxTCPPair(t)
	if setTCPMuxBacklog(conn, 512<<10) == nil {
		t.Skip("TCP_NOTSENT_LOWAT is unavailable")
	}
	sock := &wssMuxProbeSocket{TCPConn: conn}
	synctest.Test(t, func(t *testing.T) {
		carrier := WSMuxSharedTelemetry(sock)
		pressure, rtt := WSMuxPressureWithRTT(carrier)
		if rtt == nil {
			t.Fatal("RTT reader was not installed")
		}
		pressure()
		if got := sock.probes.Load(); got != 1 {
			t.Fatalf("admission without a writer sample made %d probes, want 1", got)
		}
		tune := newWSMuxBacklogTuner(carrier)
		if tune == nil {
			t.Fatal("writer tuner was not installed")
		}
		time.Sleep(wsMuxSampleInterval)
		tune(time.Now())
		pressure()
		if got := sock.probes.Load(); got != 3 {
			t.Fatalf("admission repeated the writer's TCP_INFO read: %d total probes, want 3", got)
		}
		// Read without the scheduler's outer cache to check the writer sample
		// at the expiry boundary.
		sample := newTCPMuxPressureReader(carrier, nil)
		time.Sleep(wsMuxWriterSampleMaxAge)
		sample()
		if got := sock.probes.Load(); got != 4 {
			t.Fatalf("admission reused an expired writer sample: %d total probes, want 4", got)
		}
		time.Sleep(wssMuxBacklogSampleInterval - wsMuxWriterSampleMaxAge)
		tune(time.Now())
		if got := sock.probes.Load(); got != 5 {
			t.Fatalf("admission changed the writer's sampling cadence: %d total probes, want 5", got)
		}
	})
}

func TestShortWriteWaitsBehindLessBulkOnOneWSSMuxCarrier(t *testing.T) {
	const oldQueue = 512 << 10
	// Set the comparison socket's threshold explicitly so the test is
	// independent of host sysctls and TCP send buffer autotuning.
	baseline := wssMuxBulkAheadOfShortWrite(t, oldQueue)
	limited := wssMuxBulkAheadOfShortWrite(t, wssMuxUnsentLimit)
	t.Logf("bulk payload before short write: large queue=%d bytes, limited queue=%d bytes", baseline, limited)
	// The kernel may cap the fixture's socket buffer below the reference
	// threshold. Even then the lower threshold should save two bulk frames.
	if baseline-limited < 64<<10 {
		t.Fatalf("short write still waited behind %d of %d bulk bytes", limited, baseline)
	}
}

func wssMuxBulkAheadOfShortWrite(t *testing.T, queue int) int {
	t.Helper()
	sender, peer, socket := wssMuxBacklogPair(t)
	raw := setTCPMuxBacklog(socket, queue)
	if raw == nil {
		t.Fatal("could not set the fixture's TCP_NOTSENT_LOWAT")
	}
	var sendBuffer int
	var bufferErr error
	if err := raw.Control(func(fd uintptr) {
		sendBuffer, bufferErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	}); err != nil || bufferErr != nil {
		t.Fatalf("read fixture SO_SNDBUF: %v, %v", err, bufferErr)
	}
	// TLS and kernel packet metadata also occupy the socket's send buffer.
	// Use a reachable unsent-byte watermark when the kernel clamps SO_SNDBUF.
	watermark := uint32(min(queue, sendBuffer*3/4))

	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := NewWatchedMuxSession(WSMuxStream(sender), cfg, smux.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	bulk, err := session.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	short, err := session.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	wire := WSMuxStream(peer)
	if err := wire.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	readFrame := func() (uint32, []byte) {
		t.Helper()
		var header [smuxHeaderSize]byte
		if _, err := io.ReadFull(wire, header[:]); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, binary.LittleEndian.Uint16(header[2:4]))
		if _, err := io.ReadFull(wire, data); err != nil {
			t.Fatal(err)
		}
		return binary.LittleEndian.Uint32(header[4:8]), data
	}
	for _, stream := range []*smux.Stream{bulk, short} {
		if id, data := readFrame(); id != stream.ID() || len(data) != 0 {
			t.Fatalf("unexpected stream open: id=%d payload=%d bytes", id, len(data))
		}
	}

	// Stop reading until the kernel has buffered many bulk frames. Read the
	// wire thereafter to count actual payload bytes ahead of the short write.
	bulkDone := make(chan error, 1)
	go func() {
		_, err := bulk.Write(make([]byte, 4<<20))
		bulkDone <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	var queued uint32
	for time.Now().Before(deadline) {
		if info := readMuxTCPInfo(socket); info != nil {
			queued = info.Notsent_bytes
			if queued >= watermark {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	if queued < watermark {
		t.Fatalf("bulk never filled the TCP queue: %d bytes, wanted %d", queued, watermark)
	}
	shortDone := make(chan error, 1)
	go func() {
		_, err := short.Write([]byte("ping"))
		shortDone <- err
	}()
	bulkAhead := 0
	for {
		id, data := readFrame()
		if id == short.ID() {
			if string(data) != "ping" {
				t.Fatalf("wrong short payload %q", data)
			}
			break
		}
		if id != bulk.ID() || len(data) == 0 {
			t.Fatalf("unexpected frame: id=%d payload=%d bytes", id, len(data))
		}
		bulkAhead += len(data)
		// Give the queued writer CPU time even on very fast loopback links.
		time.Sleep(time.Millisecond)
	}
	if err := <-shortDone; err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	<-bulkDone
	return bulkAhead
}

func TestWSMuxBacklogPolicyProtectsWideAndRecoveringCarriers(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name           string
		window         uint32
		acked          uint64
		receiveLimited uint64
		lost           uint32
		nextSample     time.Duration
		limited        bool
		want           bool
	}{
		{name: "persistently constrained receiver", window: 64 << 10, acked: 32 << 10, receiveLimited: 90_000, want: true},
		{name: "constrained after the limit", window: 64 << 10, acked: 32 << 10, receiveLimited: 90_000, limited: true, want: true},
		{name: "wide receiver window", window: 256 << 10, receiveLimited: 90_000, limited: true},
		{name: "fast acknowledgements", window: 64 << 10, acked: 1 << 20, receiveLimited: 90_000, limited: true},
		{name: "short burst of receive pressure", window: 64 << 10, receiveLimited: 30_000, limited: true},
		{name: "loss recovery", window: 64 << 10, receiveLimited: 90_000, lost: 1, limited: true},
		{name: "new observation after idle", window: 64 << 10, receiveLimited: 90_000, limited: true, nextSample: time.Second},
		{name: "missing window information without receive pressure", acked: 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tuner wssMuxBacklogTuner
			if tuner.update(&unix.TCPInfo{}, now) {
				t.Fatal("enabled on first sample")
			}
			pressured := &unix.TCPInfo{
				Snd_wnd: 64 << 10, Notsent_bytes: wssMuxUnsentLimit,
				Busy_time: 100_000, Rwnd_limited: 90_000, Bytes_acked: 32 << 10,
			}
			if tuner.update(pressured, now.Add(wssMuxBacklogSampleInterval)) {
				t.Fatal("enabled after a single constrained interval")
			}
			tuner.limited = tc.limited
			elapsed := tc.nextSample
			if elapsed == 0 {
				elapsed = wssMuxBacklogSampleInterval
			}
			info := &unix.TCPInfo{
				Snd_wnd: tc.window, Notsent_bytes: wssMuxUnsentLimit,
				Bytes_acked: pressured.Bytes_acked + tc.acked, Rwnd_limited: pressured.Rwnd_limited + tc.receiveLimited,
				Busy_time: pressured.Busy_time + 100_000, Lost: tc.lost,
			}
			if got := tuner.update(info, now.Add(wssMuxBacklogSampleInterval+elapsed)); got != tc.want {
				t.Fatalf("limit = %v, want %v", got, tc.want)
			}
			if tuner.update(nil, now.Add(2*time.Second)) {
				t.Fatal("kept the limit without TCP information")
			}
		})
	}
}

func TestWSMuxBacklogAdaptsToPausedTCPReceiver(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	dialer := net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var optionErr error
		if err := raw.Control(func(fd uintptr) {
			optionErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, 16<<10)
		}); err != nil {
			return err
		}
		return optionErr
	}}
	receiver, err := dialer.DialContext(t.Context(), "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	sender, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	tcp := sender.(*net.TCPConn)
	if err := tcp.SetWriteBuffer(1 << 20); err != nil {
		t.Fatal(err)
	}

	const originalLimit = 512 << 10
	raw := setTCPMuxBacklog(tcp, originalLimit)
	if raw == nil {
		t.Skip("TCP_NOTSENT_LOWAT is unavailable")
	}
	readLimit := func() int {
		t.Helper()
		var value int
		var optionErr error
		if err := raw.Control(func(fd uintptr) {
			value, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
		}); err != nil || optionErr != nil {
			t.Fatalf("read TCP_NOTSENT_LOWAT: %v, %v", err, optionErr)
		}
		return value
	}
	t.Setenv(wssMuxBacklogEnv, "0")
	if newWSMuxBacklogTuner(tcp) != nil || readLimit() != originalLimit {
		t.Fatal("disabled tuning should preserve the existing socket threshold")
	}
	if err := os.Unsetenv(wssMuxBacklogEnv); err != nil {
		t.Fatal(err)
	}
	tune := newWSMuxBacklogTuner(tcp)
	if tune == nil {
		t.Fatal("default mode should adapt the TCP carrier")
	}
	if readLimit() != originalLimit {
		t.Fatal("changed the threshold before measuring the receiver")
	}
	started := time.Now()
	tune(started)
	bulkDone := make(chan struct{})
	go func() {
		defer close(bulkDone)
		_, _ = sender.Write(make([]byte, 4<<20))
	}()
	defer func() {
		sender.Close()
		<-bulkDone
	}()
	for time.Since(started) < 2*time.Second && readLimit() != wssMuxUnsentLimit {
		time.Sleep(10 * time.Millisecond)
		tune(time.Now())
	}
	if got := readLimit(); got != wssMuxUnsentLimit {
		t.Fatalf("paused receiver left TCP_NOTSENT_LOWAT at %d; TCP_INFO: %+v", got, readMuxTCPInfo(tcp))
	}
	// The first write after a long pause must start with the original limit
	// while the tuner obtains new evidence about the path.
	tune(time.Now().Add(time.Second))
	if got := readLimit(); got != originalLimit {
		t.Fatalf("TCP_NOTSENT_LOWAT after idle = %d, want %d", got, originalLimit)
	}
}

func wssMuxBacklogPair(t *testing.T) (*websocket.Conn, *websocket.Conn, *net.TCPConn) {
	t.Helper()
	upgrader := websocket.Upgrader{
		Subprotocols:    []string{WSMuxBinaryProtocol},
		WriteBufferSize: wsWriteBufferSize,
		WriteBufferPool: wsWriteBuffers,
	}
	upgraded := make(chan *websocket.Conn, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err == nil {
			upgraded <- conn
		}
	}))
	t.Cleanup(server.Close)
	dialer := net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var optionErr error
		if err := raw.Control(func(fd uintptr) {
			optionErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, 16<<10)
		}); err != nil {
			return err
		}
		return optionErr
	}}
	wsDialer := websocket.Dialer{
		TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig,
		NetDialContext:  dialer.DialContext,
		Subprotocols:    []string{WSMuxBinaryProtocol},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	peer, _, err := wsDialer.DialContext(ctx, "wss"+strings.TrimPrefix(server.URL, "https"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	sender := <-upgraded
	t.Cleanup(func() { sender.Close() })
	socket := tcpMuxPressureConn(sender.NetConn()).(*net.TCPConn)
	if err := socket.SetWriteBuffer(1 << 20); err != nil {
		t.Fatal(err)
	}
	return sender, peer, socket
}

func TestWSMuxBacklogAdaptsDuringFramedBulkWrites(t *testing.T) {
	t.Setenv(wssMuxBacklogEnv, "1")
	sender, peer, socket := wssMuxBacklogPair(t)
	const originalLimit = 512 << 10
	raw := setTCPMuxBacklog(socket, originalLimit)
	if raw == nil {
		t.Skip("TCP_NOTSENT_LOWAT is unavailable")
	}

	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := NewWatchedWSMuxSession(WSMuxStream(sender), sender.NetConn(), cfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	bulk, err := session.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = bulk.Write(make([]byte, 4<<20))
	}()
	defer func() {
		session.Close()
		<-done
	}()
	wire := WSMuxStream(peer)
	if err := wire.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// A receiver that consumes about 6.5 Mbit/s keeps the advertised window
	// small while the smux writer continues to make progress between samples.
	for range 100 {
		if _, err := io.CopyN(io.Discard, wire, 16<<10); err != nil {
			t.Fatal(err)
		}
		var option int
		var optionErr error
		if err := raw.Control(func(fd uintptr) {
			option, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
		}); err != nil || optionErr != nil {
			t.Fatalf("read TCP_NOTSENT_LOWAT: %v, %v", err, optionErr)
		}
		if option == wssMuxUnsentLimit {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("framed carrier did not adapt to receiver backpressure; TCP_INFO: %+v", readMuxTCPInfo(socket))
}
