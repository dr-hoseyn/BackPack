package network

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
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
	c.startMessage(tlsRecordPlaintextSize * 2)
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
			c.startMessage(tlsRecordPlaintextSize * 2)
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
		for _, size := range []int{4096, 4097, 8191, 8192, 65520, 65535} {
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

func TestHybridRecordJoinedBurst(t *testing.T) {
	for _, fail := range []bool{false, true} {
		raw := new(recordSink)
		c := &hybridRecordConn{Conn: raw}
		var want bytes.Buffer
		c.startMessage(65536 + 16)
		for i := range 4 {
			p := bytes.Repeat([]byte{byte(i + 1)}, tlsRecordPlaintextSize+22)
			want.Write(p)
			if n, e := c.Write(p); e != nil || n != len(p) || raw.dst.Len() != 0 {
				t.Fatal("premature flush", i, n, e)
			}
			clear(p)
		}
		tail := []byte("last")
		if fail {
			raw.fail = net.ErrClosed
		}
		n, e := c.Write(tail)
		if fail {
			if n != 0 || e != net.ErrClosed || c.endBurst() != net.ErrClosed {
				t.Fatal("lost write failure", n, e)
			}
			continue
		}
		want.Write(tail)
		if n != len(tail) || e != nil || c.endBurst() != nil || !bytes.Equal(raw.dst.Bytes(), want.Bytes()) {
			t.Fatal("corrupt burst", n, e)
		}
		if c.stageLimit != 0 || len(c.pending) != 0 || cap(c.pending) > 4*(tlsRecordPlaintextSize+512) {
			t.Fatal("incorrect staging", cap(c.pending))
		}
	}
}

func TestHybridOwnedPairWebSocket(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	for _, sender := range []*websocket.Conn{server, client} {
		peer := client
		if sender == client {
			peer = server
		}
		ws := WSMuxAnnouncementStream(sender).(*webSocketStream)
		progress := new(MuxWriteProgress)
		socket := &muxVectorSocket{muxSocket: &muxSocket{Conn: ws, progress: progress}, writer: ws}
		calls := 0
		stop := progress.Watch(9, func() { calls++ })
		open := announcementHeader(2, 0, 0, 9)
		first := announcementHeader(2, smuxDataCommand, 65520, 9)
		tail := announcementHeader(2, smuxDataCommand, 16, 9)
		storage := make([]byte, smux.FrameHeadroom)
		storage = append(storage, bytes.Repeat([]byte{42}, 65520)...)
		storage = append(storage, tail...)
		storage = append(storage, bytes.Repeat([]byte{19}, 16)...)
		want := bytes.Join([][]byte{open, first, storage[smux.FrameHeadroom:]}, nil)
		if _, e := socket.WriteOwnedPair(first, tail, storage[:len(storage)-1]); e != io.ErrShortBuffer || calls != 0 {
			t.Fatal("invalid size", e, calls)
		}
		if _, e := ws.WriteBuffers([][]byte{open, nil}); e != nil {
			t.Fatal(e)
		}
		if n, e := socket.WriteOwnedPair(first, tail, storage); e != nil || n != len(want)-len(open) || calls != 2 {
			t.Fatal(n, e, calls)
		}
		clear(storage)
		peer.SetReadDeadline(time.Now().Add(4 * time.Second))
		kind, b, e := peer.ReadMessage()
		if kind != websocket.BinaryMessage || e != nil || !bytes.Equal(want, b) {
			t.Fatal(kind, len(b), e)
		}
		stop()
	}
}

type partialRecordSink struct {
	net.Conn
	calls, failAt int
	err           error
}

func (s *partialRecordSink) Write(p []byte) (int, error) {
	s.calls++
	if s.calls == s.failAt {
		return len(p) - 1, s.err
	}
	return len(p), nil
}
func TestHybridRecordPartialBoundary(t *testing.T) {
	for _, failAt := range []int{1, 2} {
		for _, cause := range []error{nil, net.ErrClosed} {
			raw := &partialRecordSink{failAt: failAt, err: cause}
			c := &hybridRecordConn{Conn: raw}
			c.startMessage(2 * tlsRecordPlaintextSize)
			if _, e := c.Write(make([]byte, tlsRecordPlaintextSize+22)); e != nil {
				t.Fatal(e)
			}
			n, e := c.Write([]byte("tail"))
			want := cause
			if want == nil {
				want = io.ErrShortWrite
			}
			if raw.calls != failAt || e != want || n != 3*(failAt-1) {
				t.Errorf("failed record %d: calls=%d n=%d err=%v", failAt, raw.calls, n, e)
			}
			if c.endBurst() != want || len(c.pending) != 0 {
				t.Fatal("failed record was retried")
			}
			if n, e := c.Write([]byte("later")); n != 0 || e != want || raw.calls != failAt {
				t.Errorf("error not sticky: calls=%d n=%d err=%v", raw.calls, n, e)
			}
		}
	}
}
