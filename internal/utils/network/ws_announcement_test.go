package network

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func announcementPair(tb testing.TB, secure, framed bool) (*websocket.Conn, *websocket.Conn, *wsTLSRecordConn) {
	tb.Helper()
	return announcementPairOn(tb, secure, framed, nil, "")
}

func announcementPairOn(tb testing.TB, secure, framed bool, listener net.Listener, addr string) (*websocket.Conn, *websocket.Conn, *wsTLSRecordConn) {
	return announcementPairWithDial(tb, secure, framed, listener, addr, nil)
}

func announcementPairWithDial(tb testing.TB, secure, framed bool, listener net.Listener, addr string, dialContext func(context.Context, string, string) (net.Conn, error)) (*websocket.Conn, *websocket.Conn, *wsTLSRecordConn) {
	tb.Helper()
	accepted := make(chan *websocket.Conn, 1)
	// Match both production WSSMux peers for the isolated transport
	// comparison. Ordinary protocol tests still use library defaults.
	readSize := 0
	if listener != nil && dialContext != nil {
		readSize = wsReadBufferSize
	}
	up := websocket.Upgrader{ReadBufferSize: readSize, WriteBufferSize: wsWriteBufferSize, WriteBufferPool: wsWriteBuffers}
	if framed {
		up.Subprotocols = []string{WSMuxBinaryProtocol}
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(WSMuxResponse(w), r, nil)
		if err != nil {
			tb.Error(err)
			return
		}
		accepted <- conn
	}))
	if listener != nil {
		srv.Listener.Close()
		srv.Listener = listener
	}
	raw := &wsTLSRecordListener{Listener: srv.Listener, accepted: make(chan *wsTLSRecordConn, 1)}
	srv.Listener = raw
	if secure {
		srv.StartTLS()
	} else {
		srv.Start()
	}
	tb.Cleanup(srv.Close)
	dial := websocket.Dialer{NetDialContext: dialContext, ReadBufferSize: readSize, WriteBufferSize: wsWriteBufferSize}
	if framed {
		dial.Subprotocols = []string{WSMuxBinaryProtocol}
	}
	if secure {
		dial.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	}
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	if listener != nil {
		dial.TLSClientConfig.ServerName = "127.0.0.1"
		// The isolated carrier comparisons use the same verified TLS version
		// as the strict TLS mux. Keep ordinary protocol tests unchanged.
		if dialContext != nil {
			dial.TLSClientConfig.MinVersion = tls.VersionTLS13
			dial.TLSClientConfig.MaxVersion = tls.VersionTLS13
		}
		url = "wss://" + addr
	}
	client, _, err := dial.Dial(url, nil)
	if err != nil {
		tb.Fatal(err)
	}
	server := <-accepted
	tb.Cleanup(func() { client.Close(); server.Close() })
	return server, client, <-raw.accepted
}

func announcementHeader(version, command byte, size int, id uint32) []byte {
	p := []byte{version, command, 0, 0, 0, 0, 0, 0}
	binary.LittleEndian.PutUint16(p[2:], uint16(size))
	binary.LittleEndian.PutUint32(p[4:], id)
	return p
}

func TestWSMuxAnnouncementJoinsOpenAndTargetWithoutChangingBytes(t *testing.T) {
	for _, secure := range []bool{false, true} {
		for _, version := range []byte{1, 2} {
			t.Run(fmt.Sprintf("tls=%t/v%d", secure, version), func(t *testing.T) {
				server, client, raw := announcementPair(t, secure, true)
				stream := WSMuxAnnouncementStream(server).(muxVectorWriter)
				open := announcementHeader(version, 0, 0, 7)
				wantOpen := bytes.Clone(open)
				target := append([]byte{0, 9}, []byte("8443|8444")...)
				data := announcementHeader(version, 2, len(target), 7)
				before := raw.records.Load()
				if n, err := stream.WriteBuffers([][]byte{open, nil}); n != len(open) || err != nil {
					t.Fatalf("open: n=%d err=%v", n, err)
				}
				clear(open) // smux reuses its header immediately after WriteBuffers returns.
				if n, err := stream.WriteBuffers([][]byte{data, target}); n != len(data)+len(target) || err != nil {
					t.Fatalf("target: n=%d err=%v", n, err)
				}
				client.SetReadDeadline(time.Now().Add(time.Second))
				kind, got, err := client.ReadMessage()
				want := append(append(wantOpen, data...), target...)
				if err != nil || kind != websocket.BinaryMessage || !bytes.Equal(got, want) {
					t.Fatalf("announcement split or corrupted: got=%x want=%x err=%v", got, want, err)
				}
				if secure && raw.records.Load()-before != 1 {
					t.Fatalf("announcement used %d TLS records, want one", raw.records.Load()-before)
				}
			})
		}
	}
}

func TestWSMuxAnnouncementFlushesBeforeInterleavedControlsAndData(t *testing.T) {
	for _, command := range []byte{0, 1, 2, 3, 4} {
		t.Run(fmt.Sprint(command), func(t *testing.T) {
			server, client, _ := announcementPair(t, true, true)
			stream := WSMuxAnnouncementStream(server).(muxVectorWriter)
			open := announcementHeader(2, 0, 0, 7)
			var body []byte
			if command == 2 || command == 4 {
				body = []byte("12345678")
			}
			next := announcementHeader(2, command, len(body), 9)
			if _, err := stream.WriteBuffers([][]byte{open, nil}); err != nil {
				t.Fatal(err)
			}
			if n, err := stream.WriteBuffers([][]byte{next, body}); n != len(next)+len(body) || err != nil {
				t.Fatalf("interleaved write: %d, %v", n, err)
			}
			client.SetReadDeadline(time.Now().Add(time.Second))
			_, got, err := client.ReadMessage()
			want := append(append(bytes.Clone(open), next...), body...)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("pending open lost ordering: %x, %v", got, err)
			}
		})
	}
}

func TestWSMuxAnnouncementFailureCannotAcknowledgeAnotherOpen(t *testing.T) {
	raw := &wsControlError{}
	stream := controlServerStream(t, raw)
	stream.announceOpen = true
	open := announcementHeader(2, 0, 0, 7)
	if n, err := stream.WriteBuffers([][]byte{open, nil}); n != len(open) || err != nil {
		t.Fatalf("pending open: %d, %v", n, err)
	}
	raw.writeErr = io.ErrClosedPipe
	if _, err := stream.WriteBuffers([][]byte{announcementHeader(2, 2, 1, 7), {1}}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("physical failure hidden: %v", err)
	}
	writes := raw.writes
	if n, err := stream.WriteBuffers([][]byte{open, nil}); n != 0 || !errors.Is(err, io.ErrClosedPipe) || !raw.closed || raw.writes != writes {
		t.Fatalf("failed carrier accepted another open: n=%d err=%v closed=%v", n, err, raw.closed)
	}
}

func TestWSMuxAnnouncementCloseDiscardsOnlyPendingMetadata(t *testing.T) {
	server, _, _ := announcementPair(t, true, true)
	stream := WSMuxAnnouncementStream(server).(*webSocketStream)
	open := announcementHeader(2, 0, 0, 7)
	if _, err := stream.WriteBuffers([][]byte{open, nil}); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	if n, err := stream.WriteBuffers([][]byte{open, nil}); n != 0 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed carrier acknowledged pending metadata: %d, %v", n, err)
	}
}

func TestWSMuxAnnouncementPreservesLegacyAndGenericImmediateWrites(t *testing.T) {
	t.Run("legacy", func(t *testing.T) {
		server, _, _ := announcementPair(t, true, false)
		if WSMuxAnnouncementStream(server) != server.NetConn() {
			t.Fatal("legacy raw peer received buffered framing")
		}
	})
	t.Run("generic", func(t *testing.T) {
		server, client, _ := announcementPair(t, true, true)
		stream := WSMuxStream(server).(muxVectorWriter)
		open := announcementHeader(2, 0, 0, 7)
		if _, err := stream.WriteBuffers([][]byte{open, nil}); err != nil {
			t.Fatal(err)
		}
		client.SetReadDeadline(time.Now().Add(time.Second))
		_, got, err := client.ReadMessage()
		if err != nil || !bytes.Equal(got, open) {
			t.Fatalf("generic OpenStream now waits for application data: %x, %v", got, err)
		}
	})
}

func TestWSMuxSmallAndBulkFramesKeepTheirBoundaries(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	stream := WSMuxAnnouncementStream(server).(muxVectorWriter)
	client.SetReadDeadline(time.Now().Add(3 * time.Second))
	for _, size := range []int{128, 240, 241, 65520, 128} {
		open := announcementHeader(2, 0, 0, 7)
		header := announcementHeader(2, 2, size, 7)
		body := bytes.Repeat([]byte{byte(size)}, size)
		want := append(append(bytes.Clone(open), header...), body...)
		if _, err := stream.WriteBuffers([][]byte{open, nil}); err != nil {
			t.Fatal(err)
		}
		if n, err := stream.WriteBuffers([][]byte{header, body}); n != len(header)+size || err != nil {
			t.Fatalf("size %d: wrote %d, error %v", size, n, err)
		}
		kind, got, err := client.ReadMessage()
		if err != nil || kind != websocket.BinaryMessage || !bytes.Equal(got, want) {
			t.Fatalf("size %d: received %d bytes, kind %d, error %v", size, len(got), kind, err)
		}
	}
}

func TestWSMuxClientControlFramesPreserveWireMessages(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	wire := WSMuxStream(client).(muxVectorWriter)
	update := []byte{23, 0, 0, 0, 0, 0, 1, 0}
	for _, frame := range []struct {
		command byte
		body    []byte
	}{
		{0, nil}, {3, nil}, {4, update}, {1, nil},
	} {
		header := announcementHeader(2, frame.command, len(frame.body), 7)
		want := append(bytes.Clone(header), frame.body...)
		if n, err := wire.WriteBuffers([][]byte{header, frame.body}); err != nil || n != len(want) {
			t.Fatalf("command %d wrote %d bytes: %v", frame.command, n, err)
		}
		_ = server.SetReadDeadline(time.Now().Add(time.Second))
		kind, got, err := server.ReadMessage()
		if err != nil || kind != websocket.BinaryMessage || !bytes.Equal(got, want) {
			t.Fatalf("command %d: type=%d data=%x err=%v, want %x", frame.command, kind, got, err, want)
		}
	}
}

func BenchmarkWSMuxClientControlFrames(b *testing.B) {
	for _, cmd := range []byte{1, 4} {
		b.Run(fmt.Sprint(cmd), func(b *testing.B) {
			server, client, _ := announcementPair(b, true, true)
			wire := WSMuxStream(client).(muxVectorWriter)
			var body []byte
			if cmd == 4 {
				body = make([]byte, 8)
			}
			header := announcementHeader(2, cmd, len(body), 7)
			parts := [][]byte{header, body}
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = io.Copy(io.Discard, WSMuxStream(server))
			}()
			defer func() { _ = client.Close(); _ = server.Close(); <-done }()
			b.ReportAllocs()
			b.SetBytes(int64(len(header) + len(body)))
			for b.Loop() {
				if _, err := wire.WriteBuffers(parts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkWSMuxAnnouncementFrameWriter(b *testing.B) {
	for _, size := range []int{6, 128, 65520} {
		b.Run(fmt.Sprintf("bytes-%d", size), func(b *testing.B) {
			stream := controlServerStream(b, &wsControlSink{})
			stream.announceOpen = true
			open := [][]byte{announcementHeader(2, 0, 0, 7), nil}
			data := [][]byte{announcementHeader(2, 2, size, 7), make([]byte, size)}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := stream.WriteBuffers(open); err != nil {
					b.Fatal(err)
				}
				if _, err := stream.WriteBuffers(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestWSSMuxRecentBulkObservesBothDirectionsAndExpires(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	wire := WSMuxAnnouncementStream(server)
	bulk := WSMuxRecentBulk(wire)
	if bulk() || WSMuxRecentBulk(WSMuxStream(client)) != nil {
		t.Fatal("a new carrier or the client reported server bulk traffic")
	}
	from := WebSocketStream(client)
	small := []byte("light echo")
	if _, err := from.Write(small); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(wire, make([]byte, len(small))); err != nil || bulk() {
		t.Fatalf("small control traffic marked the carrier busy: %v", err)
	}
	payload := make([]byte, wsMuxBulkReadWrite)
	if _, err := from.Write(payload); err != nil {
		t.Fatal(err)
	}
	// A bulk frame may reach the mux in many short reads.
	for range 8 {
		if _, err := io.ReadFull(wire, payload[:len(payload)/8]); err != nil {
			t.Fatal(err)
		}
	}
	if !bulk() {
		t.Fatal("incoming bulk traffic was invisible to admission")
	}
	stream := wire.(*webSocketStream)
	stream.lastBulk.Store(int64(time.Since(wsMuxActivityEpoch) - wsMuxBulkActivityWindow - time.Second))
	if bulk() {
		t.Fatal("an idle carrier retained its earlier bulk penalty")
	}
	if _, err := wire.Write(payload); err != nil || !bulk() {
		t.Fatalf("outgoing bulk traffic was invisible to admission: %v", err)
	}
}

func TestWSSMuxRecentBulkSpansSmallFramesInEitherDirection(t *testing.T) {
	for _, direction := range []string{"incoming", "outgoing"} {
		t.Run(direction, func(t *testing.T) {
			server, client, _ := announcementPair(t, true, true)
			wire := WSMuxAnnouncementStream(server)
			bulk := WSMuxRecentBulk(wire)
			sender, receiver := WebSocketStream(client), wire
			if direction == "outgoing" {
				sender, receiver = receiver, sender
			}
			frame := make([]byte, wsMuxBulkReadWrite/2)
			readback := make([]byte, len(frame))
			for i := 1; i <= 2; i++ {
				if _, err := sender.Write(frame); err != nil {
					t.Fatal(err)
				}
				if _, err := io.ReadFull(receiver, readback); err != nil {
					t.Fatal(err)
				}
				if got := bulk(); got != (i == 2) {
					t.Fatalf("recent bulk after %d small frames = %t", i, got)
				}
			}
		})
	}
}

func TestWSSMuxRecentBulkDoesNotAccumulateAcrossIdlePeriods(t *testing.T) {
	var sample wsMuxBulkSample
	start := time.Second
	afterIdle := start + 2*wsMuxBulkActivityWindow
	half := wsMuxBulkReadWrite / 2
	if sample.add(start, half) || sample.add(afterIdle, half) {
		t.Fatal("two small transfers separated by an idle period counted as recent bulk")
	}
	if !sample.add(afterIdle+time.Millisecond, half) {
		t.Fatal("the second burst did not retain its fresh bytes")
	}
}

func BenchmarkWSMuxStreamAnnouncement(b *testing.B) {
	for _, coalesce := range []bool{false, true} {
		b.Run(fmt.Sprint("combined=", coalesce), func(b *testing.B) {
			server, client, raw := announcementPair(b, true, true)
			var stream muxVectorWriter = WebSocketStream(server).(*webSocketStream)
			if coalesce {
				stream = WSMuxAnnouncementStream(server).(muxVectorWriter)
			}
			open := announcementHeader(2, 0, 0, 7)
			target := append([]byte{0, 4}, []byte("8443")...)
			data := announcementHeader(2, 2, len(target), 7)
			finished := make(chan int64, 1)
			go func() { n, _ := io.Copy(io.Discard, WebSocketStream(client)); finished <- n }()
			before := raw.records.Load()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := stream.WriteBuffers([][]byte{open, nil}); err != nil {
					b.Fatal(err)
				}
				if _, err := stream.WriteBuffers([][]byte{data, target}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(raw.records.Load()-before)/float64(b.N), "records/op")
			server.Close()
			if got, want := <-finished, int64(b.N*(len(open)+len(data)+len(target))); got != want {
				b.Fatalf("received %d bytes, want %d", got, want)
			}
		})
	}
}
