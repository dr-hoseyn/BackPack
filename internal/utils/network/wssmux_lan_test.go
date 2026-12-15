package network

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

func TestWSSMuxLANPendingSiblingPair(t *testing.T) {
	server, client, _ := announcementPair(t, true, true)
	ws := WSMuxAnnouncementStream(server).(*webSocketStream)
	ws.pairTarget = true
	socket := &muxVectorSocket{muxSocket: &muxSocket{Conn: ws}, writer: ws}
	open := announcementHeader(2, smuxSYN, 0, 7)
	_, err := ws.WriteBuffers([][]byte{open, nil})
	auditCheck(t, err)
	const size = 32752
	first := announcementHeader(2, smuxDataCommand, size, 3)
	body := bytes.Repeat([]byte{41}, size)
	storage := make([]byte, smux.FrameHeadroom)
	storage = append(storage, body...)
	storage = append(storage, first...)
	storage = append(storage, body...)
	want := bytes.Join([][]byte{first, storage[smux.FrameHeadroom:]}, nil)
	n, err := socket.WriteOwnedPair(first, first, storage)
	auditCheck(t, err)
	if n != len(want) || !ws.openPending {
		t.Fatal("sibling consumed pending SYN", n)
	}
	_, err = ws.WriteBuffers([][]byte{announcementHeader(2, smuxFIN, 0, 7), nil})
	auditCheck(t, err)
	if ws.openPending {
		t.Fatal("cancelled SYN still pending")
	}
	auditCheck(t, client.SetReadDeadline(time.Now().Add(4*time.Second)))
	_, got, err := client.ReadMessage()
	auditCheck(t, err)
	if !bytes.Equal(got, want) {
		t.Fatal("unexpected data on sibling")
	}
}

func TestWSSMuxLANBufferSelection(t *testing.T) {
	t.Setenv("BP_WSSMUX_FAST_LAN", "1")
	for _, size := range []int{0, 64 << 10, 1 << 20} {
		client := lanRecordDialWithBuffer(nil, size).(*hybridRecordConn)
		server := WSSMuxLANListenerWithBuffer(nil, size).(lanRecordListener)
		if client.manualSendBuffer != (size > 0) || server.manualSendBuffer != (size > 0) {
			t.Fatal("lost explicit send buffer", size)
		}
	}
}

func TestWSSMuxLANFourRecordFailure(t *testing.T) {
	for _, fail := range []int{1, 2} {
		raw := &partialRecordSink{failAt: fail}
		layer := &hybridRecordConn{Conn: raw, lan: true}
		layer.startMessage(2 * (32752 + smuxHeaderSize))
		record := make([]byte, tlsRecordPlaintextSize+22)
		for range 3 {
			n, err := layer.Write(record)
			if err != nil || n != len(record) || raw.calls != 0 {
				t.Fatal(n, err, raw.calls)
			}
		}
		if _, err := layer.Write(record); err != io.ErrShortWrite || layer.endBurst() != err || raw.calls != fail || len(layer.pending) != 0 {
			t.Fatal("lost or retried partial write", err, raw.calls)
		}
	}
}

func TestWSSMuxLANSelection(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	t.Setenv("BP_WSSMUX_FAST_LAN", "")
	if lanRecordDial(a) != a || WSSMuxLANListener(nil) != nil {
		t.Fatal("inactive profile changed transport")
	}
	t.Setenv("BP_WSSMUX_FAST_LAN", "1")
	lan := lanRecordDial(a)
	const large = 16 << 20
	for _, tc := range []struct {
		name                 string
		carrier              net.Conn
		version, limit, want int
		batch, enabled       bool
	}{
		{"v2", lan, 2, large, 512 << 10, false, true},
		{"lower limit", lan, 2, 256 << 10, 256 << 10, false, true},
		{"v1", lan, 1, large, large, false, false},
		{"batch", lan, 2, large, large, true, false},
		{"plain", nil, 2, large, large, false, false},
		{"ordinary", a, 2, large, large, false, false},
		{"other record layer", &hybridRecordConn{Conn: a}, 2, large, large, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BP_WSSMUX_BATCH", "")
			cfg := WSMuxSessionConfig(tc.version, MuxSettings{MaxStreamBuffer: tc.limit}, true)
			cfg.BatchWrites = tc.batch
			ws := &webSocketStream{}
			start := func(_ io.ReadWriteCloser, c *smux.Config) (*smux.Session, error) {
				if c.MaxStreamBuffer != tc.want || (ws.recordWriter != nil) != tc.enabled || c.BatchWrites != tc.batch || c.GrowReceiveWindow != tc.enabled {
					t.Fatalf("limit=%d writer=%t batch=%t", c.MaxStreamBuffer, ws.recordWriter != nil, c.BatchWrites)
				}
				return nil, io.EOF
			}
			if _, err := NewWatchedWSMuxSession(ws, tc.carrier, cfg, start, nil); err != io.EOF || cfg.MaxStreamBuffer != tc.limit || cfg.GrowReceiveWindow {
				t.Fatal(err, cfg.MaxStreamBuffer)
			}
		})
	}
}

func TestWSSMuxLANTransfer(t *testing.T) {
	testWSSMuxRecordTransfer(t, "1")
}

func TestWSSMuxBulkDrainsBeforeFIN(t *testing.T) {
	testWSSMuxRecordTransfer(t, "")
}

func testWSSMuxRecordTransfer(t *testing.T, profile string) {
	t.Helper()
	t.Setenv("BP_WSSMUX_FAST_LAN", profile)
	t.Setenv("BP_WSSMUX_BATCH", "")
	p := auditCarrier(t, 2)
	layer := recordLayer(p.wire)
	if layer == nil || layer.lan != (profile == "1") || layer.ordinary != (profile == "") {
		t.Fatal("wrong record writer")
	}
	s := p.open(t)
	defer s.close()
	deadline := time.Now().Add(10 * time.Second)
	auditCheck(t, s.a.SetDeadline(deadline))
	auditCheck(t, s.b.SetDeadline(deadline))
	for i, ends := range []auditStream{s, {s.b, s.a}} {
		// Cross the window repeatedly, including an odd tail and FIN.
		src := make([]byte, 2<<20+37)
		auditFill(src, i)
		want := sha256.Sum256(src)
		done := make(chan error, 1)
		go func() {
			err := auditSend(ends.a, src)
			if err == nil {
				err = ends.a.CloseWrite()
			}
			done <- err
		}()
		got, err := io.ReadAll(io.LimitReader(ends.b, int64(len(src)+1)))
		auditCheck(t, err)
		auditCheck(t, <-done)
		if sha256.Sum256(got) != want || sha256.Sum256(src) != want {
			t.Fatal("changed payload")
		}
	}
	layer.outputMu.Lock()
	defer layer.outputMu.Unlock()
	if cap(layer.pending) == 0 || len(layer.pending) != 0 || layer.stageLimit != 0 || layer.writeErr != nil {
		t.Fatal("record writer did not gather and drain")
	}
}

// Exercise the actual TCP writer below TLS. A full record must be copied
// before TLS reuses its buffer, then released even on an odd final record.
func TestWSSMuxBulkRecordLifetime(t *testing.T) {
	t.Setenv("BP_WSSMUX_FAST_LAN", "")
	t.Setenv("BP_WSSMUX_BATCH", "")
	conn, peer := muxTCPPair(t)
	defer conn.Close()
	defer peer.Close()
	layer := lanRecordDial(conn).(*hybridRecordConn)
	if !layer.ordinary || tcpMuxPressureConn(layer) != conn {
		t.Fatal("lost TCP socket or selected the LAN profile")
	}
	for _, tc := range []struct {
		version        int
		batch, enabled bool
	}{
		{1, false, false}, {2, true, false}, {2, false, true},
	} {
		cfg := WSMuxSessionConfig(tc.version, MuxSettings{}, true)
		cfg.BatchWrites = tc.batch
		ws := &webSocketStream{}
		start := func(_ io.ReadWriteCloser, c *smux.Config) (*smux.Session, error) {
			if (ws.recordWriter == layer) != tc.enabled || ws.queueFrames != tc.enabled ||
				c.PreferShortWrites != tc.enabled || cfg.PreferShortWrites ||
				c.MaxStreamBuffer != DefaultMuxStreamBuffer || c.GrowReceiveWindow {
				t.Fatal("unexpected WSSMux profile", tc)
			}
			return nil, io.EOF
		}
		if _, err := NewWatchedWSMuxSession(ws, layer, cfg, start, nil); err != io.EOF {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(4 * time.Second)
	auditCheck(t, conn.SetDeadline(deadline))
	auditCheck(t, peer.SetDeadline(deadline))
	record := bytes.Repeat([]byte{9}, tlsRecordPlaintextSize+22)
	// Handshake and control writes never enter the staging buffer.
	auditCheck(t, auditSend(layer, []byte{7}))
	if layer.pending != nil {
		t.Fatal("staged a control write")
	}
	layer.startMessage(5 * tlsRecordPlaintextSize)
	auditCheck(t, auditSend(layer, record))
	layer.releaseRecordBuffer()
	if len(layer.pending) != len(record) {
		t.Fatal("first full record not staged")
	}
	want := append([]byte{7}, record...)
	clear(record)
	auditCheck(t, auditSend(layer, record))
	if len(layer.pending) != 0 {
		t.Fatal("pair not drained")
	}
	auditCheck(t, layer.endBurst())
	want = append(want, record...)
	got := make([]byte, len(want))
	_, err := io.ReadFull(peer, got)
	auditCheck(t, err)
	if !bytes.Equal(got, want) {
		t.Fatal("changed encrypted bytes")
	}

	layer.startMessage(2 * tlsRecordPlaintextSize)
	auditCheck(t, auditSend(layer, record))
	auditCheck(t, conn.Close())
	if err := layer.endBurst(); err == nil || layer.pending != nil || layer.stageLimit != 0 {
		t.Fatal("lost deferred flush failure")
	}
	if n, err := layer.Write([]byte{1}); n != 0 || err != layer.writeErr {
		t.Fatal("write resumed after failure")
	}
}

func TestWSSMuxHeartbeatReleasesRecordBuffer(t *testing.T) {
	t.Setenv("BP_WSSMUX_FAST_LAN", "")
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	auditCheck(t, err)
	server, client, raw := announcementPairOn(t, true, true, WSSMuxLANListener(l), l.Addr().String())
	deadline := time.Now().Add(4 * time.Second)
	auditCheck(t, server.SetWriteDeadline(deadline))
	auditCheck(t, client.SetReadDeadline(deadline))
	ws := WSMuxAnnouncementStream(server).(*webSocketStream)
	layer := recordLayer(raw)
	if layer == nil || !layer.ordinary {
		t.Fatal("missing TCP record writer")
	}
	ws.recordWriter = layer
	send := func(header, body []byte) {
		t.Helper()
		n, err := ws.WriteBuffers([][]byte{header, body})
		auditCheck(t, err)
		_, got, err := client.ReadMessage()
		auditCheck(t, err)
		if n != len(header)+len(body) || !bytes.Equal(got, append(header, body...)) {
			t.Fatal("changed frame")
		}
	}
	body := bytes.Repeat([]byte{7}, 32752)
	header := announcementHeader(2, smuxPSH, len(body), 3)
	// Let TLS finish ramping up its record size.
	for range 4 {
		send(header, body)
	}
	if cap(layer.pending) == 0 {
		t.Fatal("missing reusable bulk buffer")
	}
	send(announcementHeader(2, smuxNOP, 0, 0), nil)
	if layer.pending != nil {
		t.Fatal("heartbeat retained a staging buffer")
	}
	send(header, body)
	if cap(layer.pending) == 0 {
		t.Fatal("gathering did not resume")
	}
}
