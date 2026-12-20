package network

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/backpack/backpack/internal/utils"
	"github.com/xtaci/smux"
	"io"
	"net"
	"testing"
	"time"
)

func TestS2Idle(t *testing.T) {
	cfg := WSMuxSessionConfig(2, MuxSettings{}, true)
	p := auditCarrierWithConfig(t, "127.0.0.1:0", cfg)
	x := p.open(t)
	before := p.wire.records.Load()
	time.Sleep(43 * time.Second) // normal 20 s NOP and 40 s timeout tick
	if p.wire.records.Load() < before+2 {
		t.Fatal("missing idle traffic")
	}
	auditCheck(t, x.echo(100))
	x.close()
	s2End(t, p)
}
func TestS2Churn(t *testing.T) {
	for i := range 12 {
		p := auditCarrier(t, 1+i%2)
		for j := range 64 {
			x := p.open(t)
			want := uint32(3 + 2*j)
			if x.a.ID() != want || x.b.ID() != want {
				t.Fatal("invalid ID progression")
			}
			auditCheck(t, x.echo(i*64+j))
			x.close()
		}
		s2End(t, p)
	}
}
func TestS2Concurrent(t *testing.T) {
	for _, mode := range []string{"v1", "v2", "batch"} {
		t.Run(mode, func(t *testing.T) {
			v := 2
			if mode == "v1" {
				v = 1
			}
			if mode == "batch" {
				t.Setenv("BP_WSSMUX_BATCH", "1")
			}
			p := auditCarrier(t, v)
			xs := make([]auditStream, 8)
			barrier := make(chan struct{})
			completed := make(chan error, len(xs)*4)
			for i := range xs {
				x := p.open(t)
				xs[i] = x
				for direction, ends := range []auditStream{x, {x.b, x.a}} {
					src, dst := ends.a, ends.b
					n := 1<<20 + 37 + i
					if i%2 == 0 {
						n = 64
					}
					data := make([]byte, n)
					auditFill(data, i*2+direction+1)
					src.SetDeadline(time.Now().Add(10 * time.Second))
					go func() {
						<-barrier
						for range 4 {
							if err := auditSend(src, data); err != nil {
								completed <- err
								return
							}
						}
						completed <- src.CloseWrite()
					}()
					go func() {
						<-barrier
						b := make([]byte, len(data))
						for range 4 {
							if _, e := io.ReadFull(dst, b); e != nil {
								completed <- e
								return
							}
							if !bytes.Equal(b, data) {
								completed <- errors.New("mixed bytes")
								return
							}
						}
						var tail [1]byte
						if n, e := dst.Read(tail[:]); e != io.EOF || n != 0 {
							completed <- fmt.Errorf("extra %d %v", n, e)
							return
						}
						completed <- nil
					}()
				}
			}
			close(barrier)
			for range len(xs) * 4 {
				auditCheck(t, <-completed)
			}
			s2Empty(t, p)
			s2End(t, p)
		})
	}
}
func TestS2Interrupt(t *testing.T) {
	for _, kind := range []string{"local", "wire", "session"} {
		t.Run(kind, func(t *testing.T) {
			keep := auditCarrier(t, 2)
			sibling := keep.open(t)
			p := auditCarrier(t, 2)
			x := p.open(t)
			done := make(chan error, 1)
			go func() {
				n, e := x.a.Write(make([]byte, 2<<20))
				if n >= 2<<20 || e == nil {
					done <- fmt.Errorf("uninterrupted writer %d %v", n, e)
					return
				}
				done <- nil
			}()
			s2Until(t, "sender blocked", func() bool { u, _ := p.b.ReceiveBufferUsage(); return u == 262143 })
			auditCheck(t, sibling.echo(1))
			switch kind {
			case "local":
				x.a.Close()
				x.b.Close()
			case "session":
				p.a.CloseAsync()
			case "wire":
				p.wire.Close()
			}
			select {
			case e := <-done:
				auditCheck(t, e)
			case <-time.After(5 * time.Second):
				t.Fatal("lost wakeup")
			}
			if kind == "local" {
				fresh := p.open(t)
				auditCheck(t, fresh.echo(2))
				fresh.close()
				s2End(t, p)
			} else {
				for _, sess := range []*smux.Session{p.a, p.b} {
					select {
					case <-sess.WireClosed():
					case <-time.After(5 * time.Second):
						t.Fatal("wire still open")
					}
					if u, _ := sess.ReceiveBufferUsage(); u != 0 {
						t.Fatal("unreclaimed queue", u)
					}
				}
				for _, stream := range []*smux.Stream{x.a, x.b} {
					select {
					case <-stream.GetDieCh():
					case <-time.After(time.Second):
						t.Fatal("stream still live")
					}
				}
				next := auditCarrier(t, 2)
				fresh := next.open(t)
				auditCheck(t, fresh.echo(3))
				fresh.close()
				s2End(t, next)
			}
			auditCheck(t, sibling.echo(4))
			sibling.close()
			s2End(t, keep)
		})
	}
}
func TestS2Prelude(t *testing.T) {
	for _, n := range []int{0, 1, 255, 256, 65535, 65536} {
		a, b := net.Pipe()
		a.SetDeadline(time.Now().Add(3 * time.Second))
		b.SetDeadline(time.Now().Add(3 * time.Second))
		stop := make(chan error, 1)
		data := bytes.Repeat([]byte{77}, n)
		go func() { stop <- utils.SendBinaryString(a, string(data)); a.Close() }()
		got, e := utils.ReceiveBinaryString(b)
		b.Close()
		err := <-stop
		if n == 65536 {
			if err == nil || e == nil {
				t.Fatal("wrapped prelude")
			}
		} else if err != nil || e != nil || got != string(data) {
			t.Fatal(n, e, err)
		}
	}
}
