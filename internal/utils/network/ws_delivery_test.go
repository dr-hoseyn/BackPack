package network

import (
	"bytes"
	"crypto/sha256"
	"io"
	"os"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

// Exercise the exact historical stopping offset with an intentionally
// incomplete third PSH. The missing bytes are held behind a test barrier.
func TestWSMuxIncompleteThirdFrame(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	cfg := WSMuxSessionConfig(2, MuxSettings{MaxFrameSize: 65535, MaxReceiveBuffer: 32 << 20, MaxStreamBuffer: 1 << 20}, true)
	if cfg.MaxFrameSize != 65520 {
		t.Fatal(cfg.MaxFrameSize)
	}
	sess, e := smux.Server(WSMuxStream(client), cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer sess.Close()
	by := time.Now().Add(4 * time.Second)
	sess.SetDeadline(by)
	server.SetWriteDeadline(by)
	send := func(b []byte) {
		if e := server.WriteMessage(websocket.BinaryMessage, b); e != nil {
			t.Fatal(e)
		}
	}
	send(announcementHeader(2, 0, 0, 3))
	stream, e := sess.AcceptStream()
	if e != nil {
		t.Fatal(e)
	}
	stream.SetDeadline(by)
	body := make([]byte, 3*cfg.MaxFrameSize)
	for i := range body {
		body[i] = byte(i * 37)
	}
	for i := range 3 {
		p := body[i*cfg.MaxFrameSize : (i+1)*cfg.MaxFrameSize]
		if i == 2 {
			p = p[:len(p)-1]
		}
		send(append(announcementHeader(2, 2, cfg.MaxFrameSize, 3), p...))
	}
	got := make([]byte, len(body))
	if n, e := io.ReadFull(stream, got[:131040]); n != 131040 || e != nil {
		t.Fatal(n, e)
	}
	stream.SetReadDeadline(time.Now().Add(-time.Millisecond))
	if n, e := stream.Read(got[131040:]); n != 0 || !os.IsTimeout(e) {
		t.Fatalf("incomplete frame leaked %d err=%v", n, e)
	}
	stream.SetReadDeadline(by)
	send(body[len(body)-1:])
	if _, e := io.ReadFull(stream, got[131040:]); e != nil || sha256.Sum256(got) != sha256.Sum256(body) {
		t.Fatal("resume", e)
	}
}

// A window update can release a blocked payload writer. It cannot
// substitute for a digest, even after the receiver read the entire body.
func TestHybridDigestTimeoutRecovery(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	wire, peer := WSMuxAnnouncementStream(server), WSMuxStream(client)
	cfg := WSMuxSessionConfig(2, MuxSettings{MaxFrameSize: 65535, MaxReceiveBuffer: 32 << 20, MaxStreamBuffer: 1 << 20}, true)
	EnableHybridBatching(cfg, wire)
	a, e := smux.Client(wire, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	other := *cfg
	EnableHybridBatching(&other, peer)
	b, e := smux.Server(peer, &other)
	if e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	out, e := a.OpenStream()
	if e != nil {
		t.Fatal(e)
	}
	by := time.Now().Add(5 * time.Second)
	out.SetDeadline(by)
	b.SetDeadline(by)
	data := bytes.Repeat([]byte("abcd"), 256<<10)
	done := make(chan error, 1)
	go func() {
		n, e := out.Write(data)
		if n != len(data) && e == nil {
			e = io.ErrShortWrite
		}
		done <- e
	}()
	in, e := b.AcceptStream()
	if e != nil {
		t.Fatal(e)
	}
	in.SetDeadline(by)
	buf := make([]byte, len(data))
	if _, e = io.ReadFull(in, buf); e != nil {
		t.Fatal(e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	want := sha256.Sum256(data)
	sum := sha256.Sum256(buf)
	if sum != want {
		t.Fatal("corrupt payload")
	}
	var digest [32]byte
	out.SetReadDeadline(time.Now().Add(-time.Millisecond))
	if n, e := out.Read(digest[:]); n != 0 || !os.IsTimeout(e) {
		t.Fatal(n, e)
	}
	out.SetReadDeadline(by)
	for _, part := range [][]byte{sum[:1], sum[1:]} {
		if n, e := in.Write(part); n != len(part) || e != nil {
			t.Fatal(n, e)
		}
	}
	if _, e := io.ReadFull(out, digest[:]); e != nil || digest != want {
		t.Fatal("digest", e)
	}
}

func TestWSMuxDigestTimeoutRecovery(t *testing.T) {
	for _, pair := range [][2]string{{"1", "1"}, {"1", "0"}, {"0", "1"}} {
		t.Run(pair[0]+"-"+pair[1], func(t *testing.T) { checkWSMuxDigest(t, pair) })
	}
}

func checkWSMuxDigest(t *testing.T, pair [2]string) {
	server, client, _ := announcementPair(t, true, true)
	wire, peer := WSMuxAnnouncementStream(server), WSMuxStream(client)
	cfg := WSMuxSessionConfig(2, MuxSettings{MaxFrameSize: 65535, MaxReceiveBuffer: 32 << 20, MaxStreamBuffer: 1 << 20}, true)
	t.Setenv("BP_WSSMUX_BATCH", pair[0])
	a, e := NewWatchedWSMuxSession(wire, server.NetConn(), cfg, smux.Client, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	t.Setenv("BP_WSSMUX_BATCH", pair[1])
	other := *cfg
	b, e := NewWatchedWSMuxSession(peer, client.NetConn(), &other, smux.Server, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	out, e := a.OpenStream()
	if e != nil {
		t.Fatal(e)
	}
	by := time.Now().Add(5 * time.Second)
	out.SetDeadline(by)
	b.SetDeadline(by)
	data := bytes.Repeat([]byte("abcd"), 256<<10)
	done := make(chan error, 1)
	go func() {
		n, e := out.Write(data)
		if n != len(data) && e == nil {
			e = io.ErrShortWrite
		}
		done <- e
	}()
	in, e := b.AcceptStream()
	if e != nil {
		t.Fatal(e)
	}
	in.SetDeadline(by)
	buf := make([]byte, len(data))
	if _, e = io.ReadFull(in, buf); e != nil {
		t.Fatal(e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	want := sha256.Sum256(data)
	sum := sha256.Sum256(buf)
	if sum != want {
		t.Fatal("corrupt payload")
	}
	var digest [32]byte
	out.SetReadDeadline(time.Now().Add(-time.Millisecond))
	if n, e := out.Read(digest[:]); n != 0 || !os.IsTimeout(e) {
		t.Fatal(n, e)
	}
	out.SetReadDeadline(by)
	for _, part := range [][]byte{sum[:1], sum[1:]} {
		if n, e := in.Write(part); n != len(part) || e != nil {
			t.Fatal(n, e)
		}
	}
	if _, e := io.ReadFull(out, digest[:]); e != nil || digest != want {
		t.Fatal("digest", e)
	}
}
