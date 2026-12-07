package transport

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/testport"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestForwarderShutdownReleasesTCPAndUDPTogether(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	address := fmt.Sprintf("127.0.0.1:%d", testport.Free(t))
	var listeners listenerSet
	queue := make(chan LocalTCPConn, 1)
	forwarder := portForwarder{ctx: ctx, acceptUDP: true, queue: queue, listeners: &listeners, log: quietLogger()}
	done := make(chan struct{})
	go func() { forwarder.listen(address, "9000"); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("forwarder did not stop")
		}
	})
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	target, err := net.ResolveUDPAddr("udp4", address)
	if err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	ready := false
	deadline := time.After(2 * time.Second)
	for !ready {
		select {
		case <-ticker.C:
			_, _ = peer.WriteToUDP([]byte("ready"), target)
		case local := <-queue:
			local.conn.Close()
			ready = true
		case <-deadline:
			t.Fatal("UDP sibling did not carry a real datagram")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("forwarder did not join UDP shutdown")
	}
	listeners.wait(context.Background())
	tcp, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("TCP port still held after shutdown: %v", err)
	}
	tcp.Close()
	udp, err := net.ListenPacket("udp", address)
	if err != nil {
		t.Fatalf("UDP port still held after shutdown: %v", err)
	}
	udp.Close()
}

func TestWSSMuxForwardedUDPSurvivesATakenTCPPort(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	address := fmt.Sprintf("127.0.0.1:%d", testport.Free(t))
	busy, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()

	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	server.config.AcceptUDP = true
	var logged syncBuffer
	server.logger.SetOutput(&logged)
	generation := server.newGen(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.forwarder(generation).listen(address, "9000")
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("forwarder did not stop")
		}
	}()

	eventually(t, 2*time.Second, func() bool {
		select {
		case <-done:
			t.Fatal("a TCP bind error also stopped UDP forwarding")
		default:
		}
		return strings.Contains(logged.String(), "UDP listener started successfully")
	}, "the available UDP listener did not start")

	peer, err := net.Dial("udp4", address)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	const payload = "UDP while TCP is busy"
	if _, err := peer.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	var flow LocalTCPConn
	eventually(t, 2*time.Second, func() bool {
		var ok bool
		flow, ok = generation.localChannel.pop()
		return ok
	}, "the available UDP port never admitted a flow")
	defer flow.conn.Close()
	if !flow.pairing.claim() || flow.remoteAddr != network.MarkUDP("9000") {
		t.Fatalf("unexpected UDP flow target: %q", flow.remoteAddr)
	}
	buf := make([]byte, len(payload))
	n, err := network.ReadDatagram(flow.conn, buf)
	if err != nil || string(buf[:n]) != payload {
		t.Fatalf("UDP flow received %q, %v", buf[:n], err)
	}
	if err := network.WriteDatagram(flow.conn, buf[:n]); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	n, err = peer.Read(buf)
	if err != nil || string(buf[:n]) != payload {
		t.Fatalf("UDP peer received %q, %v", buf[:n], err)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the available UDP listener did not stop")
	}
	rebound, err := net.ListenPacket("udp", address)
	if err != nil {
		t.Fatalf("UDP port still held after shutdown: %v", err)
	}
	rebound.Close()
}
