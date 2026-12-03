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
	t.Setenv(wssMuxBacklogEnv, "")
	baseline := wssMuxBulkAheadOfShortWrite(t, oldQueue, oldQueue)
	t.Setenv(wssMuxBacklogEnv, "1")
	limited := wssMuxBulkAheadOfShortWrite(t, oldQueue, wssMuxUnsentLimit)
	t.Logf("bulk payload before short write: large queue=%d bytes, limited queue=%d bytes", baseline, limited)
	// Keep at least a third of the reference backlog out of the short write's way.
	if limited*3 > baseline*2 {
		t.Fatalf("short write still waited behind %d of %d bulk bytes", limited, baseline)
	}
}

func wssMuxBulkAheadOfShortWrite(t *testing.T, referenceQueue, queue int) int {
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
	defer server.Close()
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
	defer peer.Close()
	sender := <-upgraded
	defer sender.Close()
	socket := tcpMuxPressureConn(sender.NetConn()).(*net.TCPConn)
	if err := socket.SetWriteBuffer(1 << 20); err != nil {
		t.Fatal(err)
	}
	raw := setTCPMuxBacklog(socket, referenceQueue)
	if raw == nil {
		t.Fatal("could not set the fixture's TCP_NOTSENT_LOWAT")
	}
	LimitWSMuxBacklog(sender.NetConn())
	var got int
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		got, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
	}); err != nil || optionErr != nil {
		t.Fatalf("read TCP_NOTSENT_LOWAT: %v, %v", err, optionErr)
	}
	if got != queue {
		t.Fatalf("TCP_NOTSENT_LOWAT = %d, want %d", got, queue)
	}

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
			if queued >= uint32(queue) {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	if queued < uint32(queue) {
		t.Fatalf("bulk never filled the TCP queue: %d bytes, wanted %d", queued, queue)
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
