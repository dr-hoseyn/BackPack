package transport

import (
	"bytes"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils"
	"github.com/xtaci/smux"
)

func TestWSMuxHandsOffAStalledProxyHeader(t *testing.T) {
	t.Run("separate writes", func(t *testing.T) { testMuxStalledProxyHandoff(t, false) })
	t.Run("combined write", func(t *testing.T) { testMuxStalledProxyHandoff(t, true) })
}

func testMuxStalledProxyHandoff(t *testing.T, combined bool) {
	t.Helper()
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	a, b := net.Pipe()
	headerStarted, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	first, err := smux.Client(muxProxyHeaderGate{
		Conn: a, started: sync.OnceFunc(func() { close(headerStarted) }), resume: resume,
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	firstPeer, err := smux.Server(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer firstPeer.Close()
	defer release()

	c, d := net.Pipe()
	backup, err := smux.Client(c, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer backup.Close()
	backupPeer, err := smux.Server(d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer backupPeer.Close()

	local, user := net.Pipe()
	defer local.Close()
	defer user.Close()
	tcp := &muxTraceTestConn{
		Conn: local,
		dst:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080},
		src:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5000},
	}
	queue := newBalancedMuxLocalQueue(1)
	queue.retrySlowOpen = true
	limits := newLimiter(Limits{MaxConnections: 1})
	if !limits.acquire() {
		t.Fatal("could not reserve the user quota")
	}
	streams, sessions := int32(1), int32(2)
	loop := muxSession{ctx: t.Context(), local: queue, muxCon: 1, limits: limits, proxyProtocol: true,
		log: quietLogger(), streams: &streams, sessions: &sessions}
	forward := portForwarder{muxQueue: queue, expireQueued: loop.dropLocal}
	const target = "127.0.0.1:8080"
	queuedUser := LocalTCPConn{conn: tcp, remoteAddr: target, timeCreated: nowMillis()}
	if combined {
		frame, err := utils.EncodeBinaryString(target)
		if err != nil {
			t.Fatal(err)
		}
		queuedUser.targetFrame = &frame
		loop.relayFrame = cfg.MaxFrameSize
	}
	if !forward.offer(queuedUser) {
		t.Fatal("could not queue the user")
	}
	var workers sync.WaitGroup
	defer func() { release(); first.Close(); backup.Close(); workers.Wait() }()
	workers.Go(func() { loop.run(first) })
	select {
	case <-headerStarted:
	case <-time.After(time.Second):
		t.Fatal("the first carrier never started its PROXY header")
	}
	_ = firstPeer.SetDeadline(time.Now().Add(time.Second))
	abandoned, err := firstPeer.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = abandoned.SetReadDeadline(time.Now().Add(time.Second))
	if !combined {
		if got, err := utils.ReceiveBinaryString(abandoned); err != nil || got != target {
			t.Fatalf("first carrier destination = %q, err = %v", got, err)
		}
	}

	workers.Go(func() { loop.run(backup) })
	_ = backupPeer.SetDeadline(time.Now().Add(time.Second))
	healthy, err := backupPeer.AcceptStream()
	if err != nil {
		t.Fatalf("the sibling never received the pending connection: %v", err)
	}
	_ = healthy.SetReadDeadline(time.Now().Add(time.Second))
	if got, err := utils.ReceiveBinaryString(healthy); err != nil || got != target {
		t.Fatalf("sibling destination = %q, err = %v", got, err)
	}
	var header [28]byte
	if _, err := io.ReadFull(healthy, header[:]); err != nil ||
		!bytes.HasPrefix(header[:], []byte("\r\n\r\n\x00\r\nQUIT\n")) {
		t.Fatalf("sibling PROXY header = %x, err = %v", header, err)
	}

	release()
	_ = abandoned.SetReadDeadline(time.Now().Add(time.Second))
	n, err := io.Copy(io.Discard, abandoned)
	maxBytes := len(header)
	if combined {
		maxBytes += queuedUser.targetFrame.Len()
	}
	if err != nil || n > int64(maxBytes) {
		t.Fatalf("first carrier kept the abandoned stream or relayed data: %d bytes, %v", n, err)
	}
	if first.IsClosed() || limits.active.Load() != 1 {
		t.Fatal("handoff closed the first carrier or released the user's quota")
	}

	_ = user.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := user.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	var request [7]byte
	if _, err := io.ReadFull(healthy, request[:]); err != nil || string(request[:]) != "request" {
		t.Fatalf("sibling request = %q, err = %v", request, err)
	}
	user.Close()
	first.Close()
	backup.Close()
	workers.Wait()
	if limits.active.Load() != 0 || atomic.LoadInt32(&streams) != 0 || atomic.LoadInt32(&sessions) != 0 {
		t.Fatal("handoff retained a slot or stream count")
	}
}
