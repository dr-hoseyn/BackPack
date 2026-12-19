package network

import (
	"context"
	"crypto/hmac"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// This test-only HTTP boundary deliberately owns one data channel. It delegates
// TLS binding, negotiation, WS framing, admission and smux to the actual Go tree.
// Pool and control-owner semantics require the Linux integration suite.
func s2HTTP(t *testing.T, token string, version int, mode string) (*httptest.Server, chan *websocket.Conn) {
	accepted := make(chan *websocket.Conn, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || !r.TLS.HandshakeComplete || r.Method != "GET" {
			http.Error(w, "bad", 400)
			return
		}
		proof, e := WSSServerProof(r.TLS, token)
		if e != nil || !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+proof)) {
			http.Error(w, "binding", 403)
			return
		}
		answer, e := WSSServerAnswer(r.TLS, token)
		if e != nil {
			http.Error(w, "proof", 403)
			return
		}
		headers := make(http.Header)
		if mode == "wrong" {
			answer = "invalid"
		}
		if mode != "missing" {
			headers.Set(WSSServerProofHeader, answer)
		}
		up := websocket.Upgrader{}
		switch r.URL.Path {
		case "/channel":
		case WSProbePath:
			if mode != "noack" {
				headers.Set(WSProbeAckHeader, "1")
			}
		default:
			if !strings.HasPrefix(r.URL.Path, "/tunnel/") || len(r.URL.Path) != 32 {
				http.Error(w, "path", 400)
				return
			}
			if mode == "capacity" || mode == "unavailable" {
				if mode == "capacity" {
					w.Header().Set(WSMuxCapacityHeader, "exhausted")
				}
				w.WriteHeader(503)
				return
			}
			selected, floor, e := SelectWSMux(r.Header, version)
			if e != nil || selected != version || floor != 4 {
				http.Error(w, "offer", 400)
				return
			}
			if !strings.HasPrefix(mode, "raw") {
				up.Subprotocols = []string{WSMuxBinaryProtocol}
				headers.Set(WSMuxVersionHeader, strconv.Itoa(selected))
				headers.Set(WSMuxPoolHeader, "4")
				if r.Header.Get(WSMuxIdleHeader) == "1" {
					headers.Set(WSMuxIdleHeader, "1")
				}
				if r.Header.Get(WSMuxAdmissionHeader) == "1" {
					headers.Set(WSMuxAdmissionHeader, "1")
				}
			}
		}
		c, e := up.Upgrade(WSMuxResponse(w), r, headers)
		if e != nil {
			return
		}
		if mode == "full" {
			_ = RejectWSMuxAdmissionCapacity(c)
			c.Close()
			return
		}
		accepted <- c
	})
	srv := httptest.NewUnstartedServer(h)
	v := uint16(tls.VersionTLS13)
	if mode == "tls12" {
		v = tls.VersionTLS12
	}
	srv.TLS = &tls.Config{MinVersion: v, MaxVersion: v}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, accepted
}
func s2Dial(ctx context.Context, addr, path, token string, o *WSMuxOptions, tlsOptions *WSSClientOptions) (*websocket.Conn, error) {
	return WebSocketDialer(ctx, nil, addr, "", path, 6*time.Second, 30*time.Second, true, token, config.WSSMUX, false, 1, 0, 0, 0, tlsOptions, o)
}
func TestS2TLS(t *testing.T) {
	for _, mode := range []string{"tls12", "tls13", "missing", "wrong", "legacy", "legacyWrong", "noack", "probe", "capacity", "unavailable", "full"} {
		t.Run(mode, func(t *testing.T) {
			token := "fixture-local-ephemeral"
			variant := mode
			if mode == "legacy" {
				variant = "missing"
			}
			if mode == "legacyWrong" {
				variant = "wrong"
			}
			srv, ch := s2HTTP(t, token, 2, variant)
			defer func() {
				srv.Close()
				select {
				case c := <-ch:
					c.Close()
				default:
				}
			}()
			path := "/channel"
			if mode == "probe" || mode == "noack" {
				path = WSProbePath
			}
			if mode == "capacity" || mode == "unavailable" || mode == "full" {
				path = "/tunnel"
			}
			options := trustTestWSS(t, srv)
			options.AllowLegacyServer = strings.HasPrefix(mode, "legacy")
			c, e := s2Dial(t.Context(), srv.Listener.Addr().String(), path, token, &WSMuxOptions{Version: 2, PoolSize: 4, ConfirmAdmission: true}, options)
			if c != nil {
				defer c.Close()
			}
			switch mode {
			case "missing", "wrong", "legacyWrong":
				if !errors.Is(e, errWSSServerUnproven) {
					t.Fatalf("proof outcome %v", e)
				}
			case "noack":
				if e == nil || !strings.Contains(e.Error(), "acknowledge") {
					t.Fatalf("probe outcome %v", e)
				}
			case "capacity", "full":
				if !errors.Is(e, ErrWSMuxCapacity) {
					t.Fatalf("capacity %v", e)
				}
			case "unavailable":
				if !errors.Is(e, ErrWSMuxUnavailable) {
					t.Fatalf("503 %v", e)
				}
			default:
				auditCheck(t, e)
				select {
				case peer := <-ch:
					defer peer.Close()
					if path == "/channel" {
						auditCheck(t, peer.WriteMessage(websocket.BinaryMessage, []byte{0}))
						c.SetReadDeadline(time.Now().Add(2 * time.Second))
						typ, data, err := c.ReadMessage()
						auditCheck(t, err)
						if typ != websocket.BinaryMessage || len(data) != 1 || data[0] != 0 {
							t.Fatal("heartbeat")
						}
					}
				case <-time.After(3 * time.Second):
					t.Fatal("upgrade not observed")
				}
			}
		})
	}
}

func TestS2Peer(t *testing.T) {
	token, mode := os.Getenv("S2_SECRET"), os.Getenv("S2_MODE")
	if len(token) < 32 {
		t.Fatal("use isolated runner")
	}
	server := os.Getenv("S2_ROLE") == "server"
	version := 2
	if mode == "framed1" || mode == "raw" {
		version = 1
	}
	var c *websocket.Conn
	var e error
	if server {
		srv, ch := s2HTTP(t, token, version, mode)
		fmt.Println("S2READY", srv.Listener.Addr().String())
		select {
		case c = <-ch:
		case <-time.After(10 * time.Second):
			t.Fatal("missing peer")
		}
	} else {
		addr := os.Getenv("S2_ADDR")
		host, _, err := net.SplitHostPort(addr)
		if err != nil || host != "127.0.0.1" {
			t.Fatal("non-loopback")
		}
		o := &WSMuxOptions{Version: version, PoolSize: 4, LocalIdle: true, ConfirmAdmission: !strings.HasPrefix(mode, "raw") && mode != "no-confirm2"}
		c, e = s2Dial(t.Context(), addr, "/tunnel", token, o, &WSSClientOptions{})
		auditCheck(t, e)
		if o.NegotiatedVersion != version || o.LocalIdle != (!strings.HasPrefix(mode, "raw")) || o.Retirement != o.LocalIdle {
			t.Fatal("negotiation mismatch")
		}
	}
	defer c.Close()
	if (c.Subprotocol() == "binary") != (!strings.HasPrefix(mode, "raw")) {
		t.Fatal("framing mismatch")
	}
	cfg := WSMuxSessionConfig(version, MuxSettings{}, true)
	cfg.KeepAliveDisabled = true
	var sess *smux.Session
	if server {
		conn := WSMuxAnnouncementStream(c)
		var confirm func(bool) bool
		if !strings.HasPrefix(mode, "raw") && mode != "no-confirm2" {
			conn, confirm = WSMuxAdmissionStream(c)
		}
		sess, e = NewWatchedWSMuxSession(conn, c.NetConn(), cfg, smux.Client, nil)
		if confirm != nil && !confirm(e == nil) {
			t.Fatal("confirmation failed")
		}
	} else {
		sess, e = NewWatchedWSMuxSession(WSMuxStream(c), c.NetConn(), cfg, smux.Server, nil)
	}
	auditCheck(t, e)
	defer sess.Close()
	sess.SetDeadline(time.Now().Add(7 * time.Second))
	// The parent process provides a teardown barrier after both registries drain.
	for i, n := range []int{3, 1048579, 64} {
		send := make([]byte, n)
		auditFill(send, 3+i)
		reply := make([]byte, n+2)
		auditFill(reply, 33+i)
		var x *smux.Stream
		if server {
			x, e = sess.OpenStream()
		} else {
			x, e = sess.AcceptStream()
		}
		auditCheck(t, e)
		if x.ID() != uint32(3+2*i) {
			t.Fatal("wrong ID")
		}
		x.SetDeadline(time.Now().Add(7 * time.Second))
		if server {
			auditCheck(t, utils.SendBinaryString(x, "8080"))
			auditCheck(t, auditSend(x, send))
			auditCheck(t, x.CloseWrite())
			s2Read(t, x, reply)
			s2EOF(t, x)
		} else {
			target, err := utils.ReceiveBinaryString(x)
			auditCheck(t, err)
			if target != "8080" {
				t.Fatal("target mismatch")
			}
			s2Read(t, x, send)
			s2EOF(t, x)
			auditCheck(t, auditSend(x, reply))
			auditCheck(t, x.CloseWrite())
		}
		x.Close()
	}
	s2Until(t, "peer registry", func() bool {
		used, _ := sess.ReceiveBufferUsage()
		return !sess.IsClosed() && sess.NumStreams() == 0 && used == 0
	})
	fmt.Println("S2EMPTY")
	// Parent acknowledges both empty registries through stdin before teardown.
	var ok string
	if _, e := fmt.Scanln(&ok); e != nil || ok != "stop" {
		t.Fatal("missing teardown barrier")
	}
	sess.CloseAsync()
	select {
	case <-sess.WireClosed():
	case <-time.After(4 * time.Second):
		t.Fatal("leaked wire")
	}
}
