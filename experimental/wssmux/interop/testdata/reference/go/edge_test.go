package network

import (
	"bytes"
	"errors"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
	"io"
	"net"
	"testing"
	"time"
)

func TestS2Edges(t *testing.T) {
	t.Run("control", func(t *testing.T) {
		server, client, _ := announcementPair(t, true, false)
		a, b := controlwire.WS(server), controlwire.WS(client)
		a.SetReadDeadline(time.Now().Add(4 * time.Second))
		b.SetReadDeadline(time.Now().Add(4 * time.Second))
		for _, size := range []int{0, 2, 1024} {
			auditCheck(t, server.WriteMessage(websocket.BinaryMessage, make([]byte, size)))
			if _, e := b.Receive(); !errors.Is(e, controlwire.ErrNoSignal) {
				t.Fatal("skippable signal", size, e)
			}
		}
		auditCheck(t, server.WriteMessage(websocket.TextMessage, []byte("x")))
		if _, e := b.Receive(); !errors.Is(e, controlwire.ErrNoSignal) {
			t.Fatal("control type", e)
		}
		for _, sig := range []byte{utils.SG_HB, utils.SG_Chan, utils.SG_RTT, utils.SG_Closed} {
			auditCheck(t, a.Send(sig))
			got, e := b.Receive()
			auditCheck(t, e)
			if got != sig {
				t.Fatal("signal")
			}
			if sig == 0 || sig == 6 {
				auditCheck(t, b.Send(sig))
				answer, e := a.Receive()
				auditCheck(t, e)
				if answer != sig {
					t.Fatal("echo")
				}
			}
		}
		auditCheck(t, server.WriteMessage(websocket.BinaryMessage, make([]byte, 1025)))
		if _, e := b.Receive(); e == nil || errors.Is(e, controlwire.ErrNoSignal) {
			t.Fatal("missing terminal error")
		}
	})
	t.Run("announcement", func(t *testing.T) {
		server, client, _ := announcementPair(t, true, true)
		a := WSMuxAnnouncementStream(server).(*webSocketStream)
		a.pairTarget = true
		client.SetReadDeadline(time.Now().Add(4 * time.Second))
		push := func(cmd byte, id uint32, v string) []byte {
			h := announcementHeader(2, cmd, len(v), id)
			n, e := a.WriteBuffers([][]byte{h, []byte(v)})
			auditCheck(t, e)
			if n != len(h)+len(v) {
				t.Fatal("unexpected admission size")
			}
			return append(h, v...)
		}
		check := func(want []byte) {
			typ, v, e := client.ReadMessage()
			auditCheck(t, e)
			if typ != websocket.BinaryMessage || !bytes.Equal(v, want) {
				t.Fatal("message order")
			}
		}
		push(0, 3, "")
		other := push(2, 1, "B")
		check(other)
		push(1, 3, "")
		check(push(2, 1, "C"))
		first := push(0, 5, "")
		second := push(0, 7, "")
		check(append(first, second...))
	})
	t.Run("fragments", func(t *testing.T) {
		server, client, _ := announcementPair(t, true, true)
		c := WSMuxStream(server)
		c.SetDeadline(time.Now().Add(4 * time.Second))
		header := announcementHeader(2, 0, 0, 3)
		auditCheck(t, client.WriteMessage(websocket.BinaryMessage, nil))
		auditCheck(t, client.WriteMessage(websocket.BinaryMessage, header[:3]))
		tail := append(header[3:], announcementHeader(2, 1, 0, 3)...)
		auditCheck(t, client.WriteMessage(websocket.BinaryMessage, tail))
		s2Read(t, c, append(header[:3:3], tail...))
		auditCheck(t, client.WriteMessage(websocket.TextMessage, []byte("reject")))
		var buf [1]byte
		for range 2 {
			if _, e := c.Read(buf[:]); !errors.Is(e, errWSBinaryRequired) {
				t.Fatal("data text", e)
			}
		}
	})
	for _, blocked := range []bool{false, true} {
		name := "head-fin"
		if blocked {
			name = "psh-then-fin"
		}
		t.Run(name, func(t *testing.T) {
			a, b := net.Pipe()
			defer b.Close()
			b.SetDeadline(time.Now().Add(4 * time.Second))
			cfg := WSMuxSessionConfig(2, MuxSettings{MaxFrameSize: 32, MaxReceiveBuffer: 32, MaxStreamBuffer: 32}, true)
			cfg.KeepAliveDisabled = true
			sess, e := smux.Server(a, cfg)
			auditCheck(t, e)
			defer sess.Close()
			go io.Copy(io.Discard, b)
			for _, id := range []uint32{3, 5} {
				auditCheck(t, auditSend(b, announcementHeader(2, 0, 0, id)))
			}
			x, e := sess.AcceptStream()
			auditCheck(t, e)
			y, e := sess.AcceptStream()
			auditCheck(t, e)
			y.SetDeadline(time.Now().Add(4 * time.Second))
			// Start with one free token. The next accepted PSH can use 65535 bytes.
			for _, n := range []int{31, 65535} {
				auditCheck(t, auditSend(b, append(announcementHeader(2, 2, n, 3), bytes.Repeat([]byte{22}, n)...)))
			}
			s2Until(t, "one-frame debt", func() bool { u, _ := sess.ReceiveBufferUsage(); return u == 31+65535 })
			fin := announcementHeader(2, 1, 0, 5)
			if blocked {
				auditCheck(t, auditSend(b, announcementHeader(2, 2, 1, 3)))
				s2Until(t, "PSH ahead of FIN", sess.ReceiveBackpressured)
				pending := make(chan error, 1)
				go func() { pending <- auditSend(b, append([]byte{22}, fin...)) }()
				s2Read(t, x, bytes.Repeat([]byte{22}, 65535))
				auditCheck(t, <-pending)
				s2Read(t, x, bytes.Repeat([]byte{22}, 32))
			} else {
				auditCheck(t, auditSend(b, fin))
			}
			s2EOF(t, y)
			x.Close()
			y.Close()
			if used, _ := sess.ReceiveBufferUsage(); used != 0 || sess.NumStreams() != 0 {
				t.Fatal("unreclaimed debt")
			}
		})
	}
}
