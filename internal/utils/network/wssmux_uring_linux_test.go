//go:build linux && (amd64 || arm64)

package network

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/gorilla/websocket"
)

func requireWSMuxUring(t *testing.T) {
	t.Helper()
	t.Setenv(wssMuxUringEnv, "1")
	if _, err := wssMuxUring(); err != nil {
		if os.Getenv("BP_TEST_REQUIRE_IO_URING") == "1" {
			t.Fatalf("io_uring unavailable: %v", err)
		}
		t.Skipf("io_uring unavailable: %v", err)
	}
}

func TestWSSMuxIOUringDial(t *testing.T) {
	requireWSMuxUring(t)
	upgrader := websocket.Upgrader{Subprotocols: []string{WSMuxBinaryProtocol}}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, http.Header{WSProbeAckHeader: {"1"}})
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		kind, data, err := conn.ReadMessage()
		if err == nil {
			err = conn.WriteMessage(kind, data)
		}
		if err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	options := trustTestWSS(t, server)

	for _, tc := range []struct {
		name, path, setting string
		mode                config.TransportType
		wantUring           bool
	}{
		{"data", "/tunnel", "1", config.WSSMUX, true},
		{"disabled", "/tunnel", "0", config.WSSMUX, false},
		{"control", "/channel", "1", config.WSSMUX, false},
		{"probe", WSProbePath, "1", config.WSSMUX, false},
		{"non-mux", "/tunnel", "1", config.WSS, false},
		{"mixed-ring", "/tunnel", "mixed", config.WSSMUX, true},
		{"mixed-netpoll", "/tunnel", "mixed", config.WSSMUX, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(wssMuxUringEnv, tc.setting)
			conn, err := WebSocketDialer(t.Context(), nil, server.Listener.Addr().String(), "", tc.path, 2*time.Second, time.Second, true, "test-token", tc.mode, true, 1, 0, 0, 0, options)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			upgrade := conn.NetConn().(*muxUpgradeConn)
			tlsConn := upgrade.Conn.(*streamDeadlineConn).Conn.(interface{ NetConn() net.Conn })
			_, gotUring := tlsConn.NetConn().(*wssMuxUringConn)
			if gotUring != tc.wantUring {
				t.Errorf("io_uring active = %t, want %t", gotUring, tc.wantUring)
			}
			if _, ok := tcpMuxPressureConn(conn.NetConn()).(*net.TCPConn); !ok {
				t.Error("TCP pressure sampler lost the underlying socket")
			}
			conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			payload := bytes.Repeat([]byte("binary frame"), 16<<10)
			if err := conn.WriteMessage(websocket.BinaryMessage, payload); err != nil {
				t.Fatal(err)
			}
			kind, got, err := conn.ReadMessage()
			if err != nil || kind != websocket.BinaryMessage || !bytes.Equal(got, payload) {
				t.Fatalf("binary echo: kind=%d bytes=%d error=%v", kind, len(got), err)
			}
		})
	}
}

func TestWSSMuxIOUringSocketDeadlines(t *testing.T) {
	requireWSMuxUring(t)
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	peer, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	conn := wrapWSMuxDataSocket(client)
	if conn == client {
		t.Fatal("io_uring inactive")
	}

	if err := conn.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var reply [1]byte
	if n, err := conn.Read(reply[:]); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("blocked read = (%d, %v)", n, err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write([]byte{7}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, reply[:]); err != nil || reply[0] != 7 {
		t.Fatalf("read after moving deadline = (%v, %v)", reply, err)
	}
	if err := peer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(reply[:]); n != 0 || err != io.EOF {
		t.Fatalf("read after half-close = (%d, %v)", n, err)
	}

	if err := client.SetWriteBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789ABCDEF"), 256<<10)
	written, err := conn.Write(payload)
	if written <= 0 || written >= len(payload) || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("write with backpressure = (%d, %v)", written, err)
	}
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, written)
	if _, err := io.ReadFull(peer, got); err != nil || !bytes.Equal(got, payload[:written]) {
		t.Fatalf("partial write lost or duplicated data: %v", err)
	}
}
