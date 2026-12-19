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
	"github.com/xtaci/smux"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	ws "github.com/gorilla/websocket"
)

const s6token = "public-stage6-fixture"

func s6check(e error) {
	if e != nil {
		panic(e)
	}
}
func s6require(ok bool, msg string) {
	if !ok {
		panic(msg)
	}
}
func s6path(name string) string { return filepath.Join(os.Getenv("S4_PKI"), name) }

type s6conn struct {
	http.ResponseWriter
	c net.Conn
	r *bufio.Reader
}

func (u s6conn) Header() http.Header { return make(http.Header) }
func (u s6conn) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return u.c, bufio.NewReadWriter(u.r, bufio.NewWriter(u.c)), nil
}

func s6accept(raw net.Conn, secure bool, scenario string, version int) *ws.Conn {
	return timedAccept9(raw, secure, scenario, version, nil)
}
func timedAccept9(raw net.Conn, secure bool, scenario string, version int, timing *time.Time) *ws.Conn {
	proof := s6token
	h := make(http.Header)
	if secure {
		cfg, e := ServerTLSConfig(TLSSettings{CertFile: s6path("valid.pem"), KeyFile: s6path("valid-key.pem")}, func(string, ...any) {})
		s6check(e)
		tc := tls.Server(raw, cfg)
		s6check(tc.Handshake())
		st := tc.ConnectionState()
		s6require(st.Version == tls.VersionTLS13 && st.ServerName == "test.local", "version or name")
		proof, e = WSSServerProof(&st, s6token)
		s6check(e)
		reply, e := WSSServerAnswer(&st, s6token)
		s6check(e)
		h.Set(WSSServerProofHeader, reply)
		raw = tc
	}
	if timing != nil {
		*timing = time.Now()
	}
	br := bufio.NewReader(raw)
	req, e := http.ReadRequest(br)
	s6check(e)
	s6require(req.Header.Get("Authorization") == "Bearer "+proof, "binding")
	s6require(req.Header.Get("Sec-WebSocket-Extensions") == "", "compression")
	up := ws.Upgrader{ReadBufferSize: 16384, WriteBufferSize: 65544}
	switch req.URL.Path {
	case "/probe":
		h.Set(WSProbeAckHeader, "1")
	case "/channel":
	default:
		s6require(strings.HasPrefix(req.URL.Path, "/tunnel/") && len(req.URL.Path) == 32, "path")
		v, f, e := SelectWSMux(req.Header, version)
		s6check(e)
		s6require(v == version && f == 4, "offer")
		if scenario != "raw" {
			up.Subprotocols = []string{WSMuxBinaryProtocol}
			h.Set(WSMuxVersionHeader, strconv.Itoa(version))
			h.Set(WSMuxPoolHeader, "4")
			if secure {
				for _, k := range []string{WSMuxIdleHeader, WSMuxAdmissionHeader} {
					s6require(req.Header.Get(k) == "1", k)
					h.Set(k, "1")
				}
			}
		}
	}
	c, e := up.Upgrade(WSMuxResponse(s6conn{nil, raw, br}), req, h)
	s6check(e)
	if h.Get(WSMuxAdmissionHeader) == "1" {
		if scenario == "capacity" {
			s6check(RejectWSMuxAdmissionCapacity(c))
			c.Close()
			return nil
		}
		_, confirm := WSMuxAdmissionStream(c)
		s6require(confirm(true), "admit")
	}
	return c
}

func s6dial(addr, path string, secure bool, scenario string, version int) *ws.Conn {
	mode := config.WSMUX
	if secure {
		mode = config.WSSMUX
	}
	o := &WSMuxOptions{Version: version, PoolSize: 4, ConfirmAdmission: secure, LocalIdle: secure}
	opt := &WSSClientOptions{ServerName: "test.local", HTTP11Only: true, CAFile: "in-memory-test-root"}
	b, e := os.ReadFile(s6path("root.der"))
	s6check(e)
	cert, e := x509.ParseCertificate(b)
	s6check(e)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	opt.roots.Store(roots)
	c, e := WebSocketDialer(context.Background(), nil, addr, "", path, 6*time.Second, 30*time.Second, true, s6token, mode, false, 1, 0, 0, 0, opt, o)
	if scenario == "capacity" {
		s6require(errors.Is(e, ErrWSMuxCapacity), "capacity")
		return nil
	}
	s6check(e)
	if path == "/tunnel" {
		s6require(o.NegotiatedVersion == version && o.Retirement && o.LocalIdle == secure, "negotiation")
	}
	return c
}

type splitWire struct{ net.Conn }

func (w splitWire) Write(p []byte) (int, error) {
	if len(p) < 4 {
		return w.Conn.Write(p)
	}
	n, e := w.Conn.Write(p[:3])
	if e != nil {
		return n, e
	}
	k, e := w.Conn.Write(p[3:])
	return n + k, e
}
func s6mux(c *ws.Conn, server, secure bool, v int, which string) *smux.Session {
	cfg := WSMuxSessionConfig(v, MuxSettings{}, secure)
	cfg.KeepAliveDisabled = true
	var wire = WSMuxStream(c)
	var carrier net.Conn
	if secure {
		carrier = c.NetConn()
	}
	if which == "fragment" {
		wire = splitWire{wire}
	}
	if which == "keepalive" {
		cfg.KeepAliveDisabled = false
		cfg.KeepAliveInterval = 30 * time.Millisecond
		cfg.KeepAliveTimeout = 300 * time.Millisecond
	}
	start := smux.Server
	if server {
		start = smux.Client
	}
	sess, e := NewWatchedWSMuxSession(wire, carrier, cfg, start, nil)
	s6check(e)
	return sess
}
func s6stream(sess *smux.Session, open bool) *smux.Stream {
	var st *smux.Stream
	var e error
	if open {
		st, e = sess.OpenStream()
	} else {
		st, e = sess.AcceptStream()
	}
	s6check(e)
	return st
}
func s6full(st *smux.Stream, j, n int) {
	s6check(st.SetDeadline(time.Now().Add(15 * time.Second)))
	data := make([]byte, n)
	for i := range data {
		data[i] = byte((i*13 + j + 2) % 251)
	}
	done := make(chan error, 1)
	go func() {
		k, e := st.Write(data)
		if e == nil && k != n {
			e = io.ErrShortWrite
		}
		if e == nil {
			e = st.CloseWrite()
		}
		done <- e
	}()
	buf := make([]byte, n)
	_, e := io.ReadFull(st, buf)
	s6check(e)
	for i, b := range buf {
		if b != byte((i*17+j+3)%251) {
			panic("payload")
		}
	}
	var one [1]byte
	k, e := st.Read(one[:])
	s6require(k == 0 && e == io.EOF, fmt.Sprint("FIN ", e))
	s6check(<-done)
}
func s6case(t *testing.T, server bool, which string) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var l net.Listener
	var addr string
	var e error
	if server {
		l, e = net.Listen("tcp4", "127.0.0.1:0")
		s6check(e)
		defer l.Close()
		s6check(l.(*net.TCPListener).SetDeadline(time.Now().Add(20 * time.Second)))
		addr = l.Addr().String()
	}
	role := "server"
	if server {
		role = "client"
	}
	cmd := exec.CommandContext(ctx, os.Getenv("S6_PEER"), role, which, addr)
	var errout bytes.Buffer
	cmd.Stderr = &errout
	pipe, e := cmd.StdoutPipe()
	s6check(e)
	s6check(cmd.Start())
	r := bufio.NewReader(pipe)
	defer func() {
		why := recover()
		if why != nil {
			cancel()
		}
		rest, _ := io.ReadAll(r)
		e := cmd.Wait()
		if why != nil || e != nil || !strings.Contains(string(rest), "PASS "+which) {
			t.Errorf("go=%v rust=%v %s %s", why, e, rest, errout.String())
		} else {
			t.Log(strings.TrimSpace(string(rest)))
		}
	}()
	if !server {
		line, e := r.ReadString('\n')
		s6check(e)
		s6require(strings.HasPrefix(line, "READY 127.0.0.1:"), "listen")
		addr = strings.TrimSpace(strings.TrimPrefix(line, "READY "))
	}
	v := 2
	if strings.HasPrefix(which, "v1") {
		v = 1
	}
	secure := which != "plain" && which != "v1ws" && which != "fragment" && !strings.HasPrefix(which, "bad")
	var c *ws.Conn
	if server {
		raw, e := l.Accept()
		s6check(e)
		defer raw.Close()
		s6check(raw.SetDeadline(time.Now().Add(25 * time.Second)))
		c = s6accept(raw, secure, which, v)
	} else {
		c = s6dial(addr, "/tunnel", secure, which, v)
	}
	defer c.Close()
	if strings.HasPrefix(which, "bad") {
		h := []byte{2, 0, 0, 0, 3, 0, 0, 0}
		switch which {
		case "bad_version":
			h[0] = 1
		case "bad_length":
			h[2] = 1
		case "bad_command":
			h[1] = 5
		case "bad_update":
			h[1] = 4
		case "bad_eof":
			h = h[:5]
		}
		s6check(c.WriteMessage(ws.BinaryMessage, h))
		return
	}
	sess := s6mux(c, server, secure, v, which)
	defer func() {
		sess.CloseAsync()
		select {
		case <-sess.WireClosed():
		case <-time.After(5 * time.Second):
			panic("wire stuck")
		}
	}()
	s6check(sess.SetDeadline(time.Now().Add(25 * time.Second)))
	open := server != (which == "reverse")
	get := func() *smux.Stream { return s6stream(sess, open) }
	if which == "disconnect" || which == "terminate" {
		st := get()
		var b [1]byte
		_, e := io.ReadFull(st, b[:])
		s6check(e)
		if which == "disconnect" {
			c.NetConn().Close()
		}
		return
	}
	if which == "keepalive" {
		time.Sleep(700 * time.Millisecond)
	}
	if which == "window" || which == "cancel" {
		slow, fast := get(), get()
		var b [1]byte
		_, e := io.ReadFull(fast, b[:])
		s6check(e)
		s6require(b[0] == 7, "marker")
		used, _ := sess.ReceiveBufferUsage()
		s6require(used == 262144, fmt.Sprint("credit ", used))
		_, e = fast.Write([]byte{9})
		s6check(e)
		if which == "window" {
			data := make([]byte, 1<<20)
			_, e = io.ReadFull(slow, data)
			s6check(e)
			for _, x := range data {
				if x != 77 {
					panic("slow data")
				}
			}
			_, e = slow.Read(b[:])
			s6require(e == io.EOF, "slow EOF")
			s6check(slow.CloseWrite())
		} else {
			slow.Close()
		}
		s6full(fast, 8, 513)
	} else if which == "reset" {
		st := get()
		var b [1]byte
		_, e := st.Read(b[:])
		s6require(e == io.EOF, "reset is FIN")
		st.Close()
		s6full(get(), 7, 512)
	} else {
		n, size := 1, 17
		switch which {
		case "high":
			n = 1024
		case "churn":
			n = 384
		case "load":
			n = 32
			size = 262147
		case "duplex", "plain", "v1ws", "v1wss", "fragment":
			size = (2 << 20) + 17
		case "slow_writer":
			size = 8192
		}
		var live []*smux.Stream
		if which == "high" {
			for range n {
				live = append(live, get())
			}
		}
		var wg sync.WaitGroup
		errch := make(chan any, n)
		for i := range n {
			var st *smux.Stream
			if live != nil {
				st = live[i]
			} else {
				st = get()
			}
			expected := 3 + 2*i
			if which == "reverse" {
				expected--
			}
			s6require(st.ID() == uint32(expected), "sequence")
			if which == "slow_writer" {
				for range 8 {
					_, e := st.Write(bytes.Repeat([]byte{47}, 1024))
					s6check(e)
					time.Sleep(4 * time.Millisecond)
				}
			}
			if which == "load" || which == "high" {
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() {
						if v := recover(); v != nil {
							errch <- v
						}
					}()
					s6full(st, i, size+i%19)
				}()
			} else {
				s6full(st, i, size+i%19)
			}
		}
		wg.Wait()
		close(errch)
		for err := range errch {
			panic(err)
		}
	}
	line, e := r.ReadString('\n')
	s6check(e)
	s6require(strings.TrimSpace(line) == "DRAINED", line)
	until := time.Now().Add(2 * time.Second)
	for sess.NumStreams() > 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	used, _ := sess.ReceiveBufferUsage()
	s6require(!sess.IsClosed() && used == 0 && sess.NumStreams() == 0, fmt.Sprint("Go residual ", used, " ", sess.NumStreams()))
}
func TestStage6(t *testing.T) {
	for _, server := range []bool{true, false} {
		role := "server"
		if server {
			role = "client"
		}
		for _, which := range []string{"plain", "secure", "v1ws", "v1wss", "reverse", "duplex", "fragment", "high", "churn", "load", "reset", "window", "cancel", "slow_writer", "keepalive", "terminate", "disconnect", "bad_version", "bad_length", "bad_command", "bad_update", "bad_eof"} {
			t.Run("Rust_"+role+"_"+which, func(t *testing.T) { s6case(t, server, which) })
		}
	}
}
