package transport

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/testport"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

// A source whose flow could not be started must be able to start one on its
// next datagram.
//
// This is the bug that made forwarded UDP stop for good rather than for a
// moment. The implementation this replaces recorded a new source address before
// offering the flow, and left the record behind when the offer failed — so once
// a channel filled up, every later datagram from that peer was filed against a
// flow nobody was reading, and that peer was silent until the service was
// restarted. Here the failed flow is dropped whole, and the peer recovers.
func TestARefusedFlowDoesNotBlackholeTheSource(t *testing.T) {
	fw := testForwarder(t, "9000")
	local := fw.conn.LocalAddr().String()

	admitted := make(chan net.Conn, 4)
	// Read by the forwarder's own goroutine, so it is atomic rather than a bare
	// bool the race detector would rightly object to.
	var accept atomic.Bool
	go fw.run(func(conn net.Conn, target string) bool {
		if !accept.Load() {
			return false // the transport is busy: refuse this one
		}
		admitted <- conn
		return true
	})

	peer, err := net.Dial("udp", local)
	if err != nil {
		t.Fatalf("cannot reach the forwarded port: %v", err)
	}
	defer peer.Close()

	// Refused.
	if _, err := peer.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	select {
	case <-admitted:
		t.Fatal("a refused flow was admitted anyway")
	default:
	}

	// The same peer, once the transport is ready again. The old code never got
	// here: the source was already in the table, so this datagram went into a
	// queue nobody read.
	accept.Store(true)
	if _, err := peer.Write([]byte("second")); err != nil {
		t.Fatal(err)
	}
	select {
	case conn := <-admitted:
		defer conn.Close()
		buf := make([]byte, network.MaxDatagram)
		n, err := network.ReadDatagram(conn, buf)
		if err != nil {
			t.Fatalf("the admitted flow carried nothing: %v", err)
		}
		if string(buf[:n]) != "second" {
			t.Errorf("the flow carried %q, want the datagram that started it", buf[:n])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the source was blackholed: a later datagram never started a flow")
	}
}

// The mark on the target is what the far end reads to know this is UDP.
func TestAdmittedFlowsCarryTheUDPMark(t *testing.T) {
	fw := testForwarder(t, "127.0.0.1:9000")
	local := fw.conn.LocalAddr().String()
	targets := make(chan string, 1)

	go fw.run(func(conn net.Conn, target string) bool {
		select {
		case targets <- target:
		default:
		}
		return true
	})

	peer, err := net.Dial("udp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peer.Write([]byte("hello"))

	select {
	case got := <-targets:
		target, isUDP := network.SplitUDPTarget(got)
		if !isUDP {
			t.Errorf("the flow was announced as %q, which the far end will dial over TCP", got)
		}
		if target != "127.0.0.1:9000" {
			t.Errorf("the target arrived as %q", target)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no flow was ever offered")
	}
}

// The flow is a net.Conn in both directions: datagrams in come out framed, and
// framed bytes written in — split anywhere, because the tunnel decides where —
// go back to the source as whole datagrams.
func TestFlowFramesBothDirections(t *testing.T) {
	fw := testForwarder(t, "9000")
	local := fw.conn.LocalAddr().String()
	flows := make(chan net.Conn, 1)

	go fw.run(func(conn net.Conn, target string) bool {
		select {
		case flows <- conn:
		default:
		}
		return true
	})

	peer, err := net.Dial("udp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()

	sent := bytes.Repeat([]byte("abc"), 500)
	if _, err := peer.Write(sent); err != nil {
		t.Fatal(err)
	}

	var flow net.Conn
	select {
	case flow = <-flows:
	case <-time.After(2 * time.Second):
		t.Fatal("no flow was offered")
	}
	defer flow.Close()

	buf := make([]byte, network.MaxDatagram)
	n, err := network.ReadDatagram(flow, buf)
	if err != nil {
		t.Fatalf("the flow did not frame the datagram: %v", err)
	}
	if !bytes.Equal(buf[:n], sent) {
		t.Fatal("the datagram came out of the flow altered")
	}

	// Back the other way, written one byte at a time so the reassembly is
	// forced to hold state across calls.
	reply := []byte("reply-payload")
	var framed bytes.Buffer
	if err := network.WriteDatagram(&framed, reply); err != nil {
		t.Fatal(err)
	}
	for _, b := range framed.Bytes() {
		if _, err := flow.Write([]byte{b}); err != nil {
			t.Fatalf("writing a frame byte by byte: %v", err)
		}
	}

	peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 64)
	rn, err := peer.Read(got)
	if err != nil {
		t.Fatalf("the reply never reached the source: %v", err)
	}
	if !bytes.Equal(got[:rn], reply) {
		t.Errorf("the source received %q, want %q", got[:rn], reply)
	}
}

func TestWSSMuxUDPReleasesLargeReplyReassemblyAfterDelivery(t *testing.T) {
	fw, err := newUDPForwarder(quietLogger(), "127.0.0.1:0", "127.0.0.1:9")
	if err != nil {
		t.Fatal(err)
	}
	defer fw.Close()
	peer, err := net.DialUDP("udp4", nil, fw.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	flow := newUDPFlow(fw, udpFlowKey{peer: peer.LocalAddr().(*net.UDPAddr).AddrPort()})
	defer flow.Close()
	if err := peer.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	for _, payload := range [][]byte{nil, bytes.Repeat([]byte{1}, 1200), bytes.Repeat([]byte{2}, 65000)} {
		if err := network.WriteDatagram(&wire, payload); err != nil {
			t.Fatal(err)
		}
	}
	want := wire.Len() - 3
	if n, err := flow.Write(wire.Next(want)); err != nil || n != want {
		t.Fatalf("whole and partial frames consumed %d/%d bytes, error %v", n, want, err)
	}
	buf := make([]byte, network.MaxDatagram)
	checkReply := func(size int, fill byte) {
		t.Helper()
		n, err := peer.Read(buf)
		if err != nil || !bytes.Equal(buf[:n], bytes.Repeat([]byte{fill}, size)) {
			t.Fatalf("reply received %d/%d bytes, error %v", n, size, err)
		}
	}
	checkReply(0, 0)
	checkReply(1200, 1)
	if len(flow.body) != 65000-3 {
		t.Fatalf("stored %d partial bytes, want %d", len(flow.body), 65000-3)
	}
	if n, err := flow.Write(wire.Bytes()); err != nil || n != 3 {
		t.Fatalf("trailing fragment consumed %d/3 bytes, error %v", n, err)
	}
	checkReply(65000, 2)
	if cap(flow.body) != 0 {
		t.Fatalf("finished reply still holds a %d-byte reassembly buffer", cap(flow.body))
	}

	fresh := newUDPFlow(fw, flow.key)
	defer fresh.Close()
	wire.Reset()
	if err := network.WriteDatagram(&wire, bytes.Repeat([]byte{3}, 1200)); err != nil {
		t.Fatal(err)
	}
	if n, err := fresh.Write(wire.Bytes()[:1]); err != nil || n != 1 {
		t.Fatalf("first length byte consumed %d/1 bytes, error %v", n, err)
	}
	if n, err := fresh.Write(wire.Bytes()[1:]); err != nil || n != wire.Len()-1 {
		t.Fatalf("rest of frame consumed %d/%d bytes, error %v", n, wire.Len()-1, err)
	}
	checkReply(1200, 3)
	if cap(fresh.body) != 0 {
		t.Fatalf("whole payload retained a %d-byte reassembly buffer", cap(fresh.body))
	}
}

// A forwarded port whose UDP side cannot be bound must leave the tunnel
// running. It used to be fatal, so one busy datagram port took down the whole
// server — every other forwarded port with it.
func TestABusyUDPPortIsNotFatal(t *testing.T) {
	address := fmt.Sprintf("127.0.0.1:%d", testport.Free(t))
	pc, err := net.ListenPacket("udp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()

	ctx, cancel := context.WithCancel(t.Context())
	var listeners listenerSet
	queue := make(chan LocalTCPConn, 1)
	var logged syncBuffer
	logger := quietLogger()
	logger.SetOutput(&logged)
	forwarder := portForwarder{ctx: ctx, acceptUDP: true, queue: queue, listeners: &listeners, log: logger}

	done := make(chan struct{})
	go func() {
		defer close(done)
		forwarder.listen(address, "9000")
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
		return strings.Contains(logged.String(), "could not open forwarded UDP port "+address)
	}, "the busy UDP socket was not reported")
	peer := dialRetry(t, address)
	defer peer.Close()
	select {
	case local := <-queue:
		defer local.conn.Close()
		if local.remoteAddr != "9000" {
			t.Fatalf("TCP entry got unexpected target %q", local.remoteAddr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the available TCP socket did not admit its connection")
	}
}

// testForwarder binds a forwarder on an ephemeral port and cleans it up.
//
// Built here rather than through startUDPForward so the socket is bound before
// the test sends anything: a readiness check that probes the port by binding it
// can win that race and take the port the forwarder was about to use.
func testForwarder(t *testing.T, target string) *udpForwarder {
	t.Helper()
	fw, err := newUDPForwarder(quietLogger(), "127.0.0.1:0", target)
	if err != nil {
		t.Fatalf("cannot bind a UDP forwarder: %v", err)
	}
	t.Cleanup(fw.close)
	return fw
}

func TestWSSMuxStalledUDPWriteReleasesTheStreamSlot(t *testing.T) {
	fw := testForwarder(t, "9000")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1, MaxConnections: 1}, silentLogger())
	g := server.newGen(ctx)
	forward := server.forwarder(g)
	loop := server.session(g, ctx)
	if loop.udpWriteTimeout != udpIdleTimeout {
		t.Fatalf("WSSMux UDP write timeout = %v, want %v", loop.udpWriteTimeout, udpIdleTimeout)
	}
	loop.udpWriteTimeout = 150 * time.Millisecond

	a, b := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	session, err := smux.Client(a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	peer, err := smux.Server(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	server.countGeneration(g.ctx, &server.sessionCounter, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.run(session)
	}()
	defer func() { cancel(); session.Close(); <-done }()

	source := netip.MustParseAddrPort("127.0.0.1:1234")
	datagram := make([]byte, 32<<10)
	for range 16 {
		fw.deliver(udpFlowKey{peer: source}, datagram, forward.admitUDP)
	}
	stalled, err := peer.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = stalled.SetReadDeadline(time.Now().Add(time.Second))
	if target, err := utils.ReceiveBinaryString(stalled); err != nil || target != fw.target {
		t.Fatalf("stalled stream target = %q, err = %v", target, err)
	}
	// The peer leaves the remaining bytes unread until the receive window
	// fills. The write timeout should return the slot while the peer is up.
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	expired := time.NewTimer(2 * time.Second)
	defer expired.Stop()
	for server.limits.active.Load() != 0 {
		select {
		case <-tick.C:
		case <-expired.C:
			t.Fatal("stalled UDP write still held the connection slot")
		}
	}

	fw.deliver(udpFlowKey{peer: source}, []byte("next"), forward.admitUDP)
	next, err := peer.AcceptStream()
	if err != nil {
		t.Fatalf("shared carrier could not accept the next flow: %v", err)
	}
	_ = next.SetReadDeadline(time.Now().Add(time.Second))
	if target, err := utils.ReceiveBinaryString(next); err != nil || target != fw.target {
		t.Fatalf("replacement stream target = %q, err = %v", target, err)
	}
	var payload [8]byte
	n, err := network.ReadDatagram(next, payload[:])
	if err != nil || string(payload[:n]) != "next" {
		t.Fatalf("replacement flow datagram = %q, err = %v", payload[:n], err)
	}
}

func TestWSSMuxUDPReadPreservesQueuedDatagrams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fw := &udpForwarder{batchReads: true}
		flow := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:1234")})
		defer flow.Close()

		// A single datagram must never wait for another arrival.
		flow.deliver(nil)
		buf := make([]byte, udpReadBatchBytes+10)
		if n, err := flow.Read(buf); err != nil || n != 2 || !bytes.Equal(buf[:n], []byte{0, 0}) {
			t.Fatalf("single empty datagram: n=%d, err=%v", n, err)
		}

		var want bytes.Buffer
		for i := 0; i <= udpReadBatchDatagrams; i++ {
			payload := []byte{byte(i)}
			flow.deliver(payload)
			if err := network.WriteDatagram(&want, payload); err != nil {
				t.Fatal(err)
			}
		}
		n, err := flow.Read(buf)
		if err != nil || n != udpReadBatchDatagrams*3 || !bytes.Equal(buf[:n], want.Next(n)) {
			t.Fatalf("did not batch the first %d frames in order: n=%d, err=%v", udpReadBatchDatagrams, n, err)
		}
		if n, err := flow.Read(buf); err != nil || !bytes.Equal(buf[:n], want.Bytes()) {
			t.Fatalf("did not preserve the remaining frame: n=%d, err=%v", n, err)
		}

		// A frame that does not fit must remain first for the next read,
		// including when that read can carry only a prefix of the frame.
		large := bytes.Repeat([]byte{0x42}, udpReadBatchBytes)
		flow.deliver([]byte{7})
		flow.deliver(large)
		flow.deliver([]byte{8})
		if n, err := flow.Read(buf); err != nil || n != 3 || !bytes.Equal(buf[:n], []byte{0, 1, 7}) {
			t.Fatalf("first datagram before an oversized frame: n=%d, err=%v", n, err)
		}
		var header [1]byte
		if _, err := io.ReadFull(flow, header[:]); err != nil || header[0] != byte(len(large)>>8) {
			t.Fatalf("first byte of the retained frame: %x, %v", header, err)
		}
		if _, err := io.ReadFull(flow, buf[:len(large)+1]); err != nil ||
			buf[0] != byte(len(large)&255) || !bytes.Equal(buf[1:len(large)+1], large) {
			t.Fatalf("retained frame changed after a short read: %v", err)
		}
		if n, err := flow.Read(buf); err != nil || n != 3 || !bytes.Equal(buf[:n], []byte{0, 1, 8}) {
			t.Fatalf("last datagram after an oversized frame: n=%d, err=%v", n, err)
		}
	})
}

func TestWSSMuxUDPQueueWakesBlockedReaderOnDataAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fw := &udpForwarder{queueBytes: wssMuxUDPQueueBytes}
		flow := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:1234")})
		t.Cleanup(func() { flow.Close() })
		read := make(chan error, 1)
		payload := []byte{7}
		var got [3]byte
		go func() {
			_, err := io.ReadFull(flow, got[:])
			read <- err
		}()
		synctest.Wait()
		if !flow.deliver(payload) {
			t.Fatal("delivery closed the flow")
		}
		if err := <-read; err != nil || got != [3]byte{0, 1, 7} {
			t.Fatalf("read got %v, error %v", got, err)
		}
		go func() {
			_, err := flow.Read(got[:])
			read <- err
		}()
		synctest.Wait()
		flow.Close()
		if err := <-read; err != io.EOF {
			t.Fatalf("read after close: %v", err)
		}
	})
}

func TestWSSMuxUDPQueueBoundsRetainedJumboBuffers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		bandwidth int
	}{
		{name: "batched"},
		{name: "paced", bandwidth: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := NewWSMuxServer(t.Context(), &WsMuxConfig{
				Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1, BandwidthMbps: tc.bandwidth,
			}, silentLogger())
			forward := server.forwarder(server.newGen(t.Context()))
			fw := &udpForwarder{batchReads: forward.batchUDPReads, queueBytes: forward.udpQueueBytes}
			flow := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:1234")})
			t.Cleanup(func() { flow.Close() })

			// These 20 KiB datagrams each retain a roughly 64 KiB backing buffer.
			// A 512 KiB queue fits seven. Preserve the earliest arrivals.
			const held = 7
			jumbo := make([]byte, 20<<10)
			for i := range udpFlowQueue {
				jumbo[0] = byte(i)
				if !flow.deliver(jumbo) {
					t.Fatalf("overflow closed the flow at datagram %d", i)
				}
			}
			if n := flow.queuedFrames(); n != held {
				t.Fatalf("retained %d jumbo datagrams, want %d", n, held)
			}

			sibling := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:1235")})
			t.Cleanup(func() { sibling.Close() })
			sibling.deliver([]byte{9})
			var other [1]byte
			if n, err := network.ReadDatagram(sibling, other[:]); err != nil || n != 1 || other[0] != 9 {
				t.Fatalf("the other flow lost its datagram: %x, %v", other, err)
			}

			var header [1]byte
			if _, err := io.ReadFull(flow, header[:]); err != nil || int(header[0]) != len(jumbo)>>8 {
				t.Fatalf("could not read the first byte of the queued frame: %x, %v", header, err)
			}
			jumbo[0] = 100
			flow.deliver(jumbo)
			if n := flow.queuedFrames(); n != held-1 {
				t.Fatalf("a partially read frame released its buffer budget early: %d queued", n)
			}

			remaining := make([]byte, len(jumbo)+1)
			if _, err := io.ReadFull(flow, remaining); err != nil || remaining[1] != 0 {
				t.Fatalf("could not finish the first queued frame: %v", err)
			}
			flow.deliver(jumbo)
			if n := flow.queuedFrames(); n != held {
				t.Fatalf("read did not restore the queue's capacity: %d queued", n)
			}
			for _, want := range []byte{1, 2, 3, 4, 5, 6, 100} {
				n, err := network.ReadDatagram(flow, jumbo)
				if err != nil || n != len(jumbo) || jumbo[0] != want {
					t.Fatalf("datagram %d out of order or incomplete: first byte %d, size %d, err %v", want, jumbo[0], n, err)
				}
			}

			mtu := make([]byte, 1500)
			for range udpFlowQueue + 1 {
				flow.deliver(mtu)
			}
			if n := flow.queuedFrames(); n != udpFlowQueue {
				t.Fatalf("retained %d MTU-sized datagrams, want %d", n, udpFlowQueue)
			}
			if _, err := io.ReadFull(flow, header[:]); err != nil {
				t.Fatal(err)
			}
			if err := flow.Close(); err != nil {
				t.Fatal(err)
			}
			if remaining := flow.bufferedBytes.Load(); remaining != 0 {
				t.Fatalf("close left %d bytes charged to the queue", remaining)
			}
		})
	}
}
