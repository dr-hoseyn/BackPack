package network

import (
	"net"
	"os"
	"testing"
	"time"
)

func TestStrictTransportRefusesDowngrade(t *testing.T) {
	var lc net.ListenConfig
	lc.SetMultipathTCP(false)
	l, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	out := &Outbound{MPTCP: true, MPTCPRequired: true}
	dial := func(addr string) (net.Conn, error) {
		return TcpDialerVia(t.Context(), out, addr, 3*time.Second, time.Second, true, 1, 0, 0, 0)
	}
	if c, err := dial(l.Addr().String()); err == nil {
		c.Close()
		t.Fatal("accepted ordinary TCP")
	}
	if _, err = RequireMPTCP(l); err == nil {
		t.Fatal("accepted TCP listener")
	}
	if os.Getenv("BP_REQUIRE_MPTCP") != "1" {
		return
	}
	lc.SetMultipathTCP(true)
	raw, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := RequireMPTCP(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	raw.(*net.TCPListener).SetDeadline(time.Now().Add(5 * time.Second))
	var d net.Dialer
	d.SetMultipathTCP(false)
	plain, err := d.DialContext(t.Context(), "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	good, err := dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if peer.RemoteAddr().String() != good.LocalAddr().String() {
		t.Fatal("first TCP peer was admitted")
	}
}
