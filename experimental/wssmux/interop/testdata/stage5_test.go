// Overlay in the original network package. No reference file is changed.
package network

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	ws "github.com/gorilla/websocket"
)

const s5token = "public-stage5-fixture"

func s5check(e error) {
	if e != nil {
		panic(e)
	}
}
func s5require(ok bool, msg string) {
	if !ok {
		panic(msg)
	}
}
func s5path(name string) string { return filepath.Join(os.Getenv("S4_PKI"), name) }

type s5conn struct {
	http.ResponseWriter
	c net.Conn
	r *bufio.Reader
}

func (u s5conn) Header() http.Header { return make(http.Header) }
func (u s5conn) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return u.c, bufio.NewReadWriter(u.r, bufio.NewWriter(u.c)), nil
}

func s5accept(raw net.Conn, secure bool, scenario string) *ws.Conn {
	proof := s5token
	h := make(http.Header)
	if secure {
		cfg, e := ServerTLSConfig(TLSSettings{CertFile: s5path("valid.pem"), KeyFile: s5path("valid-key.pem")}, func(string, ...any) {})
		s5check(e)
		tc := tls.Server(raw, cfg)
		s5check(tc.Handshake())
		st := tc.ConnectionState()
		s5require(st.Version == tls.VersionTLS13 && st.ServerName == "test.local", "version or name")
		proof, e = WSSServerProof(&st, s5token)
		s5check(e)
		reply, e := WSSServerAnswer(&st, s5token)
		s5check(e)
		h.Set(WSSServerProofHeader, reply)
		raw = tc
	}
	br := bufio.NewReader(raw)
	req, e := http.ReadRequest(br)
	s5check(e)
	s5require(req.Header.Get("Authorization") == "Bearer "+proof, "binding")
	s5require(req.Header.Get("Sec-WebSocket-Extensions") == "", "compression")
	up := ws.Upgrader{ReadBufferSize: 16384, WriteBufferSize: 65544}
	switch req.URL.Path {
	case "/probe":
		h.Set(WSProbeAckHeader, "1")
	case "/channel":
	default:
		s5require(strings.HasPrefix(req.URL.Path, "/tunnel/") && len(req.URL.Path) == 32, "path")
		v, f, e := SelectWSMux(req.Header, 2)
		s5check(e)
		s5require(v == 2 && f == 4, "offer")
		if scenario != "raw" {
			up.Subprotocols = []string{WSMuxBinaryProtocol}
			h.Set(WSMuxVersionHeader, "2")
			h.Set(WSMuxPoolHeader, "4")
			if secure {
				for _, k := range []string{WSMuxIdleHeader, WSMuxAdmissionHeader} {
					s5require(req.Header.Get(k) == "1", k)
					h.Set(k, "1")
				}
			}
		}
	}
	c, e := up.Upgrade(WSMuxResponse(s5conn{nil, raw, br}), req, h)
	s5check(e)
	if h.Get(WSMuxAdmissionHeader) == "1" {
		if scenario == "capacity" {
			s5check(RejectWSMuxAdmissionCapacity(c))
			c.Close()
			return nil
		}
		_, confirm := WSMuxAdmissionStream(c)
		s5require(confirm(true), "admit")
	}
	return c
}

func s5dial(addr, path string, secure bool, scenario string) *ws.Conn {
	mode := config.WSMUX
	if secure {
		mode = config.WSSMUX
	}
	o := &WSMuxOptions{Version: 2, PoolSize: 4, ConfirmAdmission: secure, LocalIdle: secure}
	opt := &WSSClientOptions{ServerName: "test.local", HTTP11Only: true, CAFile: "in-memory-test-root"}
	b, e := os.ReadFile(s5path("root.der"))
	s5check(e)
	cert, e := x509.ParseCertificate(b)
	s5check(e)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	opt.roots.Store(roots)
	c, e := WebSocketDialer(context.Background(), nil, addr, "", path, 6*time.Second, 30*time.Second, true, s5token, mode, false, 1, 0, 0, 0, opt, o)
	if scenario == "capacity" {
		s5require(errors.Is(e, ErrWSMuxCapacity), "capacity")
		return nil
	}
	s5check(e)
	if path == "/tunnel" {
		s5require(o.NegotiatedVersion == 2 && o.Retirement && o.LocalIdle == secure, "negotiation")
	}
	return c
}
func s5one(l net.Listener, addr string, scenario string) (failure error) {
	defer func() {
		if why := recover(); why != nil {
			failure = fmt.Errorf("%v", why)
		}
	}()
	var raw net.Conn
	var e error
	if l != nil {
		raw, e = l.Accept()
	} else if scenario == "bad_upgrade" || scenario == "cancel_upgrade" || scenario == "raw" {
		raw, e = net.DialTimeout("tcp4", addr, 5*time.Second)
	}
	s5check(e)
	if raw != nil {
		defer raw.Close()
		s5check(raw.SetDeadline(time.Now().Add(12 * time.Second)))
	}
	switch scenario {
	case "cancel_upgrade":
		_, err := io.Copy(io.Discard, raw)
		if err != nil {
			var ne net.Error
			s5require(errors.As(err, &ne) && !ne.Timeout(), "cancel timed out")
		}
		return nil
	case "bad_upgrade":
		if l != nil {
			_, e = http.ReadRequest(bufio.NewReader(raw))
			s5check(e)
			_, e = io.WriteString(raw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: bad\r\nSec-WebSocket-Protocol: binary\r\n\r\n")
			s5check(e)
		} else {
			_, e = io.WriteString(raw, "GET /tunnel HTTP/1.1\r\nHost: test.local\r\nAuthorization: Bearer "+s5token+"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: QQ==\r\nSec-WebSocket-Protocol: binary\r\n\r\n")
			s5check(e)
			resp, e := http.ReadResponse(bufio.NewReader(raw), nil)
			s5check(e)
			s5require(resp.StatusCode == 400, "bad nonce")
		}
		return nil
	}
	path := "/tunnel"
	secure := false
	switch scenario {
	case "bound", "capacity", "control", "probe", "concurrent", "churn_tls", "slow_tls", "cut_tls":
		secure = true
	}
	if scenario == "control" {
		path = "/channel"
	}
	if scenario == "probe" {
		path = WSProbePath
	}
	var c *ws.Conn
	if l != nil {
		c = s5accept(raw, secure, scenario)
	} else if scenario == "raw" {
		d := ws.Dialer{NetDialContext: func(context.Context, string, string) (net.Conn, error) { return raw, nil }}
		c, _, e = d.Dial("ws://test.local/tunnel", http.Header{"Authorization": {"Bearer " + s5token}})
		s5check(e)
	} else {
		c = s5dial(addr, path, secure, scenario)
	}
	if scenario == "capacity" {
		return nil
	}
	defer c.Close()
	s5check(c.NetConn().SetDeadline(time.Now().Add(12 * time.Second)))
	if scenario == "raw" {
		s5require(c.Subprotocol() == "", "raw fallback")
		r := WSMuxStream(c)
		_, e = r.Write([]byte("ack"))
		s5check(e)
		var b [3]byte
		_, e = io.ReadFull(r, b[:])
		s5check(e)
		s5require(string(b[:]) == "raw", "prefix")
		return nil
	}
	s5require((path == "/tunnel" && c.Subprotocol() == "binary") || (path != "/tunnel" && c.Subprotocol() == ""), "subprotocol")
	receive := func(kind int, msg string) {
		k, b, e := c.ReadMessage()
		s5check(e)
		s5require(k == kind && string(b) == msg, "payload")
	}
	switch scenario {
	case "cut_tls", "abrupt":
		s5check(c.WriteMessage(ws.BinaryMessage, []byte("cut")))
		return nil
	case "invalid", "nonminimal", "utf8", "oversize":
		var bad []byte
		code := 1002
		mask := byte(0)
		if l == nil {
			mask = 128
		}
		switch scenario {
		case "invalid":
			bad = []byte{130, mask ^ 128}
		case "nonminimal":
			bad = []byte{130, mask | 126, 0, 7}
		case "oversize":
			bad = []byte{130, mask | 126, 4, 1}
			code = 1009
		case "utf8":
			bad = []byte{129, mask | 1}
			code = 1007
		}
		if mask != 0 && scenario != "invalid" {
			bad = append(bad, 0, 0, 0, 0)
		}
		if scenario == "utf8" {
			bad = append(bad, 0xff)
		}
		_, e = c.NetConn().Write(bad)
		s5check(e)
		c.SetCloseHandler(func(int, string) error { return nil })
		_, _, e = c.ReadMessage()
		s5require(ws.IsCloseError(e, code), fmt.Sprint("protocol close ", e))
		return nil
	case "cancel_read":
		s5check(c.WriteMessage(ws.BinaryMessage, []byte("start")))
		_, _, err := c.ReadMessage()
		s5require(err != nil, "reader still open")
		var ne net.Error
		s5require(!errors.As(err, &ne) || !ne.Timeout(), "cancel timeout")
		return nil
	case "slow", "slow_tls":
		// No reads until the Rust writer's absolute deadline has expired.
		time.Sleep(90 * time.Millisecond)
		s5check(c.WriteMessage(ws.BinaryMessage, []byte("R")))
		time.Sleep(820 * time.Millisecond)
		return nil
	case "fragment":
		pong := false
		c.SetPongHandler(func(body string) error { pong = body == "world"; return nil })
		receive(ws.TextMessage, "a😀")
		s5check(c.WriteMessage(ws.TextMessage, []byte("a😀")))
		s5check(c.WriteControl(ws.PingMessage, []byte("world"), time.Now().Add(time.Second)))
		receive(ws.BinaryMessage, "firstsecond")
		// The pong may follow the data. A second read processes it before close.
		s5check(c.WriteMessage(ws.BinaryMessage, []byte("firstsecond")))
		_, _, e = c.ReadMessage()
		s5require(ws.IsCloseError(e, 1000) && pong, fmt.Sprint("Pong or close ", e))
		return nil
	case "large", "concurrent", "plain", "bound":
		n := (2 << 20) + 17
		if scenario == "concurrent" {
			n = 262147
		}
		stream := WSMuxStream(c)
		data := make([]byte, n)
		for i := range data {
			data[i] = byte((i*13 + 2) % 251)
		}
		sent := make(chan error, 1)
		go func() {
			k, err := stream.Write(data)
			if err == nil && k != n {
				err = io.ErrShortWrite
			}
			sent <- err
		}()
		b := make([]byte, n)
		_, e = io.ReadFull(stream, b)
		writeErr := <-sent
		s5check(e)
		s5check(writeErr)
		for i, v := range b {
			s5require(v == byte((i*17+3)%251), "corrupt")
		}
	case "probe", "control":
		s5check(c.WriteMessage(ws.BinaryMessage, []byte{9}))
		receive(ws.BinaryMessage, "\x08")
	default:
		receive(ws.BinaryMessage, "hi")
		s5check(c.WriteMessage(ws.BinaryMessage, []byte("ok")))
	}
	_, _, e = c.ReadMessage()
	s5require(ws.IsCloseError(e, 1000), fmt.Sprint("close ", e))
	return nil
}

func TestStage5(t *testing.T) {
	for _, goServer := range []bool{true, false} {
		for _, scenario := range []string{"plain", "bound", "control", "probe", "raw", "capacity", "fragment", "large", "concurrent", "abrupt", "cut_tls", "invalid", "nonminimal", "utf8", "oversize", "bad_upgrade", "cancel_upgrade", "cancel_read", "slow", "slow_tls", "churn", "churn_tls"} {
			role := "server"
			if goServer {
				role = "client"
			}
			t.Run("Rust_"+role+"_"+scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 22*time.Second)
				defer cancel()
				var l net.Listener
				var addr string
				var e error
				if goServer {
					l, e = net.Listen("tcp4", "127.0.0.1:0")
					if e != nil {
						t.Fatal(e)
					}
					defer l.Close()
					s5check(l.(*net.TCPListener).SetDeadline(time.Now().Add(12 * time.Second)))
					addr = l.Addr().String()
				}
				cmd := exec.CommandContext(ctx, os.Getenv("S5_PEER"), role, scenario, addr)
				var errs bytes.Buffer
				cmd.Stderr = &errs
				stdout, e := cmd.StdoutPipe()
				if e != nil {
					t.Fatal(e)
				}
				if e = cmd.Start(); e != nil {
					t.Fatal(e)
				}
				rd := bufio.NewReader(stdout)
				if !goServer {
					line, e := rd.ReadString('\n')
					if e != nil || !strings.HasPrefix(line, "READY 127.0.0.1:") {
						_ = cmd.Wait()
						t.Fatalf("startup %v %s", e, errs.String())
					}
					addr = strings.TrimSpace(strings.TrimPrefix(line, "READY "))
				}

				k, rounds := 1, 1
				switch scenario {
				case "concurrent":
					k = 8
				case "churn":
					rounds = 128
				case "churn_tls", "bad_upgrade":
					rounds = 32
				}
				for j := 0; j < rounds; j++ {
					done := make(chan error, k)
					for i := 0; i < k; i++ {
						go func() { done <- s5one(l, addr, scenario) }()
					}
					failed := false
					for i := 0; i < k; i++ {
						if e := <-done; e != nil {
							t.Error(e)
							failed = true
						}
					}
					if failed {
						cancel()
						break
					}
				}
				out, e := io.ReadAll(rd)
				if e != nil {
					t.Error(e)
				}
				if e := cmd.Wait(); e != nil || !strings.Contains(string(out), "PASS "+scenario) {
					t.Errorf("peer %v %s", e, errs.String())
				}
				t.Log(strings.TrimSpace(string(out)))
			})
		}
	}
}
