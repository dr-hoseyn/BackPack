package e2e

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

// Run the existing forwarding and resource harness with WSSMux explicitly selected.
func s21Limited(t *testing.T, cap, mbps int) *tunnel {
	backend := startEchoBackend(t)
	link, entry := freePort(t), freePort(t)
	const key = "s21-fixture-local-00000000000001"
	srv := baseServerConfig("wssmux", link, entry, backend.addr, key)
	cli := baseClientConfig("wssmux", fmt.Sprintf("127.0.0.1:%d", link), key, nil)
	srv.MaxConnections = cap
	srv.BandwidthMbps = mbps
	tun := runPair(t, srv, cli, entry, link)
	if e := tun.waitReady(tunnelReadyTimeout); e != nil {
		t.Fatal(e)
	}
	return tun
}
func TestS21Bandwidth(t *testing.T) {
	tun := s21Limited(t, 0, 8)
	msg := bytes.Repeat([]byte{0x41, 0x68}, 1<<20)
	at := time.Now()
	if e := tun.roundTrip(msg); e != nil {
		t.Fatal(e)
	}
	if time.Since(at) < 1200*time.Millisecond {
		t.Fatal("8 Mbit/s cap bypassed")
	}
	t.Log("2 MiB echo", time.Since(at))
}
func TestS21Permits(t *testing.T) {
	tun := s21Limited(t, 3, 0)
	open := func() (net.Conn, error) {
		c, e := net.DialTimeout("tcp", tun.Entry, time.Second)
		if e != nil {
			return nil, e
		}
		defer c.SetDeadline(time.Time{})
		c.SetDeadline(time.Now().Add(2 * time.Second))
		_, e = c.Write([]byte("ping"))
		var out [4]byte
		if e == nil {
			_, e = io.ReadFull(c, out[:])
		}
		if e != nil {
			c.Close()
			return nil, e
		}
		if string(out[:]) != "ping" {
			t.Fatal("bad echo")
		}
		return c, nil
	}
	// The harness readiness probe may still be releasing a permit.
	await := func() net.Conn {
		end := time.Now().Add(6 * time.Second)
		for time.Now().Before(end) {
			c, e := open()
			if e == nil {
				return c
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("no permit")
		return nil
	}
	var held []net.Conn
	for range 3 {
		c := await()
		defer c.Close()
		held = append(held, c)
	}
	if c, e := open(); e == nil {
		c.Close()
		t.Fatal("fourth transfer went through while three slots occupied")
	}
	held[0].Close()
	await().Close()
}
func TestS21Datagrams(t *testing.T) {
	entry := startForwardingTunnel(t, "wssmux", startUDPEcho(t))
	until := time.Now().Add(tunnelReadyTimeout)
	for udpRoundTrip(entry, []byte("ready")) != nil {
		if time.Now().After(until) {
			t.Fatal("no UDP readiness")
		}
		time.Sleep(250 * time.Millisecond)
	}
	const flows = 8
	responses := make(chan error, flows)
	gate := make(chan struct{})
	for id := range flows {
		c, e := net.Dial("udp", entry)
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		go func() {
			<-gate
			responses <- func() error {
				for j, n := range []int{1, 64, 1400, 8000, 7, 32000, 63} {
					msg := make([]byte, n)
					for k := range msg {
						msg[k] = byte(id*29 + 17*j + k)
					}
					c.SetDeadline(time.Now().Add(4 * time.Second))
					if _, e := c.Write(msg); e != nil {
						return e
					}
					reply := make([]byte, 65536)
					m, e := c.Read(reply)
					if e != nil {
						return e
					}
					if !bytes.Equal(msg, reply[:m]) {
						return fmt.Errorf("flow %d sent %d received %d or mixed bytes", id, n, m)
					}
				}
				return nil
			}()
		}()
	}
	close(gate)
	for range flows {
		if e := <-responses; e != nil {
			t.Error(e)
		}
	}
}
