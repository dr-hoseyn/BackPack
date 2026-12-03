//go:build linux

package network

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
	"golang.org/x/sys/unix"
)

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
	t.Setenv(wssMuxBacklogEnv, "")
	if newWSMuxBacklogTuner(tcp) != nil || readLimit() != originalLimit {
		t.Fatal("default mode should preserve the existing socket threshold")
	}
	t.Setenv(wssMuxBacklogEnv, "1")
	tune := newWSMuxBacklogTuner(tcp)
	if tune == nil {
		t.Fatal("missing tuner for the enabled TCP carrier")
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
	session, err := NewWatchedWSMuxSession(WSMuxStream(sender), sender.NetConn(), cfg, smux.Client)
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

func TestWSMuxBacklogShortEchoDuringConstrainedBulk(t *testing.T) {
	t.Setenv(wssMuxBacklogEnv, "0")
	withoutTuning := wssMuxConstrainedShortEcho(t, 512<<10)
	t.Setenv(wssMuxBacklogEnv, "1")
	withTuning := wssMuxConstrainedShortEcho(t, wssMuxUnsentLimit)
	t.Logf("shared-carrier short echo: off=%v on=%v", withoutTuning, withTuning)
	// At the fixture's 800 KiB/s receive rate, draining 64 KiB takes
	// about 80 ms. Keep a smaller margin for socket and scheduler jitter.
	if withTuning+40*time.Millisecond >= withoutTuning {
		t.Fatalf("short echo did not gain a meaningful share of a receive interval: off=%v on=%v", withoutTuning, withTuning)
	}
}

func wssMuxConstrainedShortEcho(t *testing.T, wantLimit int) time.Duration {
	t.Helper()
	sender, peer, socket := wssMuxBacklogPair(t)
	raw := setTCPMuxBacklog(socket, 512<<10)
	if raw == nil {
		t.Skip("TCP_NOTSENT_LOWAT is unavailable")
	}

	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	sending, err := NewWatchedWSMuxSession(WSMuxStream(sender), sender.NetConn(), cfg, smux.Client)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sending.Close() })
	paced := &pacedMuxReceiver{Conn: WSMuxStream(peer)}
	receiving, err := NewWatchedMuxSession(paced, cfg, smux.Server)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { receiving.Close() })

	bulk, err := sending.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	short, err := sending.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	bulkPeer, err := receiving.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	shortPeer, err := receiving.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	const payload = "ping"
	reply := make(chan error, 1)
	go func() {
		var buf [len(payload)]byte
		if _, err := io.ReadFull(shortPeer, buf[:]); err != nil {
			reply <- err
			return
		}
		_, err := shortPeer.Write(buf[:])
		reply <- err
	}()
	bulkWritten := make(chan error, 1)
	bulkRead := make(chan error, 1)
	go func() {
		_, err := bulk.Write(make([]byte, 2<<20))
		bulkWritten <- err
	}()
	go func() {
		_, err := io.CopyN(io.Discard, bulkPeer, 2<<20)
		bulkRead <- err
	}()
	timer := time.NewTimer(6 * time.Second)
	defer timer.Stop()
	t.Cleanup(func() {
		sending.Close()
		receiving.Close()
	})
	for end := time.Now().Add(1200 * time.Millisecond); time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	var limit int
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		limit, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
	}); err != nil || optionErr != nil {
		t.Fatalf("read fixture TCP_NOTSENT_LOWAT: %v, %v", err, optionErr)
	}
	if limit != wantLimit {
		t.Fatalf("TCP_NOTSENT_LOWAT before short echo = %d, want %d", limit, wantLimit)
	}
	if err := short.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, err := short.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	var got [len(payload)]byte
	if _, err := io.ReadFull(short, got[:]); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	if string(got[:]) != payload {
		t.Fatalf("short echo = %q, want %q", got, payload)
	}
	for _, result := range []<-chan error{reply, bulkWritten, bulkRead} {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-timer.C:
			t.Fatal("bulk or short stream did not complete")
		}
	}
	return elapsed
}

// Gate the receiver's application reads while the actual TCP socket, TLS,
// WebSocket framing and smux streams all use their normal write paths.
type pacedMuxReceiver struct {
	net.Conn
	remaining int
	next      time.Time
}

func (r *pacedMuxReceiver) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining == 0 {
		if delay := time.Until(r.next); delay > 0 {
			time.Sleep(delay)
		}
		r.next = time.Now().Add(20 * time.Millisecond)
		r.remaining = 16 << 10
	}
	n, err := r.Conn.Read(p[:min(len(p), r.remaining)])
	r.remaining -= n
	return n, err
}
