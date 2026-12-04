package manage

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

type ctDropFirstVerdictConn struct {
	net.PacketConn
	dropped chan struct{}
}

func (c ctDropFirstVerdictConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	select {
	case <-c.dropped:
		return c.PacketConn.WriteTo(p, addr)
	default:
		close(c.dropped)
		return len(p), nil
	}
}

func TestConnTestUDPVerdictCanBeRetriedUntilReceipt(t *testing.T) {
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close() // TCP stays silent so the client must use UDP.
	udp, err := net.ListenPacket("udp4", tcp.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()

	const secret = "verdict-receipt-test"
	dropped := make(chan struct{})
	c := &ctCoordinator{
		tok:            secret,
		udp:            ctDropFirstVerdictConn{PacketConn: udp, dropped: dropped},
		verdict:        "payload",
		fetched:        make(chan struct{}),
		udpVerdictSent: make(chan struct{}, 1),
	}
	go c.serveUDP()

	peer, err := net.Dial("udp4", udp.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
	request, _, err := ctSeal(secret, "request", nil, []byte("result "+secret))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(request); err != nil {
		t.Fatal(err)
	}
	select {
	case <-dropped:
	case <-time.After(2 * time.Second):
		t.Fatal("coordinator did not send the first verdict")
	}

	// A legacy peer can retry the same result command without sending a receipt.
	retry, nonce, err := ctSeal(secret, "request", nil, []byte("result "+secret))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(retry); err != nil {
		t.Fatal(err)
	}
	var response [128]byte
	n, err := peer.Read(response[:])
	if err != nil {
		t.Fatal(err)
	}
	reply, _, err := ctOpen(secret, "reply", nonce, response[:n])
	if err != nil || string(reply) != "done payload" {
		t.Fatalf("retry returned %q, %v", reply, err)
	}
	select {
	case <-c.fetched:
		t.Fatal("a UDP write was counted as confirmed delivery")
	default:
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	released := make(chan struct{})
	go func() {
		c.waitForVerdict(ctx)
		close(released)
	}()
	result, err := ctAskContext(ctx, "127.0.0.1", tcp.Addr().(*net.TCPAddr).Port, "result "+secret)
	if err != nil || result != "done payload" {
		t.Fatalf("UDP fallback returned %q, %v", result, err)
	}
	select {
	case <-released:
		if ctx.Err() != nil {
			t.Fatal("coordinator waited until cancellation after confirmed delivery")
		}
	case <-ctx.Done():
		t.Fatal("client received the verdict but coordinator did not record its receipt")
	}
}

func TestConnTestLegacyUDPVerdictHasABoundedRetryWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &ctCoordinator{fetched: make(chan struct{}), udpVerdictSent: make(chan struct{}, 1)}
		c.udpVerdictSent <- struct{}{}
		start := time.Now()
		c.waitForVerdict(t.Context())
		if elapsed := time.Since(start); elapsed != 6*time.Second {
			t.Fatalf("legacy UDP retry window was %v, want 6s", elapsed)
		}
		select {
		case <-c.fetched:
			t.Fatal("ending the retry window marked the verdict as received")
		default:
		}
	})
}
