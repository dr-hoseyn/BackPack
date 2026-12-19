package network_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils"
	h "github.com/backpack/backpack/internal/utils/handlers"
	n "github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func s2ok(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func s2TCP(t *testing.T) (net.Conn, *net.TCPConn) {
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	s2ok(t, e)
	defer l.Close()
	dial, e := net.DialTimeout("tcp4", l.Addr().String(), time.Second)
	s2ok(t, e)
	incoming, e := l.Accept()
	s2ok(t, e)
	t.Cleanup(func() { incoming.Close(); dial.Close() })
	dial.SetDeadline(time.Now().Add(9 * time.Second))
	return incoming, dial.(*net.TCPConn)
}
func TestS2Relay(t *testing.T) {
	for _, v := range []int{1, 2} {
		t.Run(string(rune('0'+v)), func(t *testing.T) {
			ch := make(chan *websocket.Conn, 1)
			host := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u := websocket.Upgrader{Subprotocols: []string{"binary"}}
				c, e := u.Upgrade(n.WSMuxResponse(w), r, nil)
				if e == nil {
					ch <- c
				}
			}))
			defer host.Close()
			d := websocket.Dialer{TLSClientConfig: host.Client().Transport.(*http.Transport).TLSClientConfig.Clone(), Subprotocols: []string{"binary"}}
			client, _, e := d.Dial("wss://"+host.Listener.Addr().String(), nil)
			s2ok(t, e)
			server := <-ch
			cfg := n.WSMuxSessionConfig(v, n.MuxSettings{}, true)
			a, e := n.NewWatchedWSMuxSession(n.WSMuxAnnouncementStream(server), server.NetConn(), cfg, smux.Client, nil)
			s2ok(t, e)
			defer a.Close()
			b, e := n.NewWatchedWSMuxSession(n.WSMuxStream(client), client.NetConn(), cfg, smux.Server, nil)
			s2ok(t, e)
			defer b.Close()
			for _, phase := range []string{"user-first", "backend-first", "duplex", "cancel"} {
				x, e := a.OpenStream()
				s2ok(t, e)
				s2ok(t, utils.SendBinaryString(x, "8080"))
				y, e := b.AcceptStream()
				s2ok(t, e)
				dst, e := utils.ReceiveBinaryString(y)
				s2ok(t, e)
				if dst != "8080" {
					t.Fatal("prelude")
				}
				entry, user := s2TCP(t)
				exit, backend := s2TCP(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan bool, 2)
				log := logrus.New()
				log.SetOutput(io.Discard)
				go func() {
					h.TCPConnectionHandler(ctx, true, entry, metrics.CountedConn(x), log, nil, 0, false)
					done <- true
				}()
				go func() {
					h.TCPConnectionHandler(ctx, false, metrics.CountedConn(y), exit, log, nil, 0, false)
					done <- true
				}()
				proxy := make([]byte, 28)
				_, e = io.ReadFull(backend, proxy)
				s2ok(t, e)
				expected := []byte{13, 10, 13, 10, 0, 13, 10, 81, 85, 73, 84, 10, 33, 17, 0, 12, 127, 0, 0, 1, 127, 0, 0, 1}
				expected = binary.BigEndian.AppendUint16(expected, uint16(user.LocalAddr().(*net.TCPAddr).Port))
				expected = binary.BigEndian.AppendUint16(expected, uint16(entry.LocalAddr().(*net.TCPAddr).Port))
				if !bytes.Equal(proxy, expected) {
					t.Fatal("invalid proxy bytes")
				}
				send := func(c *net.TCPConn, v []byte, done chan<- error) {
					_, e := io.Copy(c, bytes.NewReader(v))
					if e == nil {
						e = c.CloseWrite()
					}
					done <- e
				}
				recv := func(c *net.TCPConn, v []byte) {
					got, e := io.ReadAll(io.LimitReader(c, int64(len(v)+1)))
					s2ok(t, e)
					if !bytes.Equal(got, v) {
						t.Fatal("TCP bytes", phase, len(got))
					}
				}
				sent := make(chan error, 2)
				req := bytes.Repeat([]byte("abcd"), 262145)
				reply := bytes.Repeat([]byte("zyx"), 174763)
				switch phase {
				case "user-first", "backend-first":
					if phase == "backend-first" {
						user, backend = backend, user
					}
					go send(user, req, sent)
					recv(backend, req)
					s2ok(t, <-sent)
					go send(backend, reply, sent)
					recv(user, reply)
					s2ok(t, <-sent)
				case "duplex":
					go send(user, req, sent)
					go send(backend, reply, sent)
					read := make(chan bool, 1)
					go func() {
						got, e := io.ReadAll(io.LimitReader(user, int64(len(reply)+1)))
						read <- e == nil && bytes.Equal(got, reply)
					}()
					recv(backend, req)
					if !<-read {
						t.Fatal("duplex reply")
					}
					s2ok(t, <-sent)
					s2ok(t, <-sent)
				case "cancel":
					_, e := user.Write([]byte("live"))
					s2ok(t, e)
					tag := make([]byte, 4)
					_, e = io.ReadFull(backend, tag)
					s2ok(t, e)
					if string(tag) != "live" {
						t.Fatal("cancellation barrier")
					}
					cancel()
				}
				for range 2 {
					select {
					case <-done:
					case <-time.After(4 * time.Second):
						t.Fatal("relay still running", phase)
					}
				}
				cancel()
				user.Close()
				backend.Close()
				if a.IsClosed() || b.IsClosed() || a.NumStreams() != 0 || b.NumStreams() != 0 {
					t.Fatal("registry", phase)
				}
				for _, sess := range []*smux.Session{a, b} {
					if n, _ := sess.ReceiveBufferUsage(); n != 0 {
						t.Fatal("credit leak")
					}
				}
			}
		})
	}
}
