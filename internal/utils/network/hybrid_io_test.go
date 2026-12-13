package network

import (
	"bytes"
	"errors"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
	"io"
	"net"
	"os"
	"runtime"
	"testing"
	"time"
)

func TestHybridRecordReadAhead(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := &hybridRecordConn{Conn: a}
	if tcpMuxPressureConn(c) != a {
		t.Fatal("wrapped socket unavailable")
	}
	input := bytes.Repeat([]byte("abcd"), 32<<10)
	done := make(chan error, 1)
	go func() { _, err := b.Write(input); b.Close(); done <- err }()
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	got := make([]byte, len(input))
	if _, err := io.ReadFull(c, got[:3]); err != nil || c.records != nil {
		t.Fatal("small read", err)
	}
	if _, err := io.ReadFull(c, got[3:16384]); err != nil || c.records == nil || c.records.Buffered() == 0 {
		t.Fatal("no read ahead", err)
	}
	if _, err := io.ReadFull(c, got[16384:]); err != nil || !bytes.Equal(got, input) {
		t.Fatal("truncated read", err)
	}
	if _, err := c.Read(got); err != io.EOF {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type recordSink struct {
	net.Conn
	dst   bytes.Buffer
	short bool
	fail  error
}

func (w *recordSink) Write(p []byte) (int, error) {
	if w.fail != nil {
		return 0, w.fail
	}
	if w.short && len(p) > 0 {
		p = p[:len(p)-1]
	}
	return w.dst.Write(p)
}

func TestHybridRecordBurst(t *testing.T) {
	raw := new(recordSink)
	c := &hybridRecordConn{Conn: raw}
	record := bytes.Repeat([]byte{7}, tlsRecordPlaintextSize+22)
	want := bytes.Clone(record)
	c.startBurst()
	if n, e := c.Write(record); n != len(record) || e != nil || raw.dst.Len() != 0 {
		t.Fatal(n, e)
	}
	clear(record)
	if n, e := c.Write([]byte{8}); n != 1 || e != nil {
		t.Fatal(n, e)
	}
	if !bytes.Equal(raw.dst.Bytes(), append(want, 8)) {
		t.Fatal("lost order or reused TLS buffer")
	}
	raw.dst.Reset()
	if _, e := c.Write(record); e != nil {
		t.Fatal(e)
	}
	if e := c.endBurst(); e != nil || !bytes.Equal(raw.dst.Bytes(), record) {
		t.Fatal("odd record", e)
	}
	raw.dst.Reset()
	if _, e := c.Write(record); e != nil || raw.dst.Len() != len(record) {
		t.Fatal("unexpected buffering outside a frame", e)
	}
}

func TestHybridRecordBurstErrors(t *testing.T) {
	record := make([]byte, tlsRecordPlaintextSize+22)
	for _, pair := range []bool{false, true} {
		for _, want := range []error{io.ErrShortWrite, net.ErrClosed} {
			raw := new(recordSink)
			c := &hybridRecordConn{Conn: raw}
			c.startBurst()
			if _, e := c.Write(record); e != nil {
				t.Fatal(e)
			}
			if want == io.ErrShortWrite {
				raw.short = true
			} else {
				raw.fail = want
			}
			if pair {
				if _, e := c.Write(record); e != want {
					t.Fatal("pair", e)
				}
			}
			if e := c.endBurst(); e != want || len(c.pending) != 0 || c.vec[0] != nil || c.vec[1] != nil {
				t.Fatal("lost deferred error", e)
			}
			if n, e := c.Write(record); n != 0 || e != want {
				t.Fatal(n, e)
			}
		}
	}
}

func TestHybridRecordTCPRead(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	a, err := net.Dial("tcp4", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	c := &hybridRecordConn{Conn: b}
	input := bytes.Repeat([]byte("arbitrary record boundaries"), 10000)
	done := make(chan error, 1)
	go func() { _, e := a.Write(input); done <- e }()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, e := c.Read(nil); n != 0 || e != nil {
		t.Fatal(n, e)
	}
	got := make([]byte, len(input))
	for start := 0; start < len(got); {
		end := min(len(got), start+8192+start%8191)
		if _, e := io.ReadFull(c, got[start:end]); e != nil {
			t.Fatal(e)
		}
		start = end
	}
	if e := <-done; e != nil || !bytes.Equal(got, input) {
		t.Fatal("scatter lost bytes", e)
	}
	if runtime.GOOS == "linux" && c.scatter == nil {
		t.Fatal("missed scatter path")
	}
	c.SetReadDeadline(time.Now().Add(-time.Second))
	if _, e := c.Read(got); !errors.Is(e, os.ErrDeadlineExceeded) {
		t.Fatal(e)
	}
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	a.Close()
	if n, e := c.Read(got); n != 0 || e != io.EOF {
		t.Fatal(n, e)
	}
}

func TestHybridOwnedWebSocket(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	for _, sender := range []*websocket.Conn{server, client} {
		peer := client
		if sender == client {
			peer = server
		}
		ws := WSMuxAnnouncementStream(sender).(*webSocketStream)
		peer.SetReadDeadline(time.Now().Add(4 * time.Second))
		if e := sender.WriteOwnedBinary(make([]byte, 1)); e != io.ErrShortBuffer {
			t.Fatal(e)
		}
		for _, size := range []int{8192, 65520, 65535} {
			open := announcementHeader(2, 0, 0, 7)
			data := announcementHeader(2, 2, size, 7)
			payload := bytes.Repeat([]byte{byte(size)}, size)
			storage := append(make([]byte, smux.FrameHeadroom), payload...)
			if _, e := ws.WriteBuffers([][]byte{open, nil}); e != nil {
				t.Fatal(e)
			}
			if n, e := ws.writeOwned(data, storage); e != nil || n != size+len(data) {
				t.Fatal(n, e)
			}
			clear(storage)
			want := append(append(bytes.Clone(open), data...), payload...)
			kind, msg, e := peer.ReadMessage()
			if kind != websocket.BinaryMessage || e != nil || !bytes.Equal(msg, want) {
				t.Fatal(size, len(msg), e)
			}
			if e := sender.WriteMessage(websocket.BinaryMessage, []byte("next")); e != nil {
				t.Fatal(e)
			}
			if _, msg, e := peer.ReadMessage(); e != nil || string(msg) != "next" {
				t.Fatal(e)
			}
		}
	}
}
