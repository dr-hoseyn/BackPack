package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

func TestWSSMuxCarrierRepairPreservesABurstWhileControlIsWriting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1, Heartbeat: time.Minute}, silentLogger())
		g := s.newGen(ctx)
		repairs := newWSSMuxCarrierRepairs()
		if !g.seat.sit(ctx, func() {}, func() { g.carrierRepairs = repairs }, func(context.Context, func()) {}) {
			t.Fatal("could not install the control owner")
		}
		if !g.localChannel.push(LocalTCPConn{timeCreated: nowMillis()}, nil) {
			t.Fatal("could not queue a waiting user")
		}

		peer, wire := net.Pipe()
		loop := s.control(g, ctx, func() {})
		loop.link = controlwire.Net(wire)
		loop.carrierRepairs = repairs
		done := make(chan struct{})
		go func() { defer close(done); loop.run() }()
		defer func() { cancel(); peer.Close(); <-done }()

		const failedCarriers = 4
		s.countGeneration(ctx, &s.sessionCounter, failedCarriers)
		carrier := s.session(g, g.seat.client())
		carrier.failed(nil, io.ErrClosedPipe)
		synctest.Wait() // The first repair is blocked writing to the unread peer.

		var failures sync.WaitGroup
		for i := 1; i < failedCarriers; i++ {
			failures.Go(func() { carrier.failed(nil, io.ErrClosedPipe) })
		}
		failures.Wait()

		// The peer has not opened a replacement. Each failed carrier's
		// request should reach it once it can read the control channel.
		if err := peer.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= failedCarriers; i++ {
			if got, err := utils.ReceiveBinaryByte(peer); err != nil || got != utils.SG_Chan {
				t.Fatalf("repair %d of %d: got signal %d, err %v, want SG_Chan", i, failedCarriers, got, err)
			}
		}
	})
}

func TestWSSMuxBlockedCarrierRepairLeavesTimeForQueuedDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
		g := server.newGen(ctx)

		startControl := func(repairs *wssMuxCapacityQueue) (net.Conn, <-chan struct{}) {
			peer, wire := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			loop := server.control(g, ctx, func() {})
			loop.link = controlwire.Net(wire)
			loop.carrierRepairs = repairs
			done := make(chan struct{})
			go func() { defer close(done); loop.run() }()
			return peer, done
		}

		repairs := newWSSMuxCarrierRepairs()
		repairs.offer(nowMillis() + pairingTimeout.Milliseconds())
		_, blocked := startControl(repairs)
		synctest.Wait()
		if len(repairs.wakeups()) != 0 {
			t.Fatal("control did not start writing the carrier repair")
		}

		time.Sleep(pairingTimeout - time.Second)
		server.queueCapacityRequest(g, nowMillis())
		synctest.Wait()
		select {
		case <-blocked:
			t.Fatal("carrier repair stopped before its pairing write budget elapsed")
		default:
		}

		time.Sleep(time.Second + time.Millisecond)
		synctest.Wait()
		select {
		case <-blocked:
		default:
			t.Fatal("blocked carrier repair still held the writer after the pairing budget")
		}

		replacement, _ := startControl(nil)
		if got := readSignal(t, replacement, time.Second); got != utils.SG_Chan {
			t.Fatalf("replacement received signal %d, want the queued capacity request", got)
		}
	})
}

func TestWSSMuxCarrierRepairKeepsTheWaitingUsersOriginalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
		g := s.newGen(ctx)
		repairs := newWSSMuxCarrierRepairs()
		if !g.seat.sit(ctx, func() {}, func() { g.carrierRepairs = repairs }, func(context.Context, func()) {}) {
			t.Fatal("could not install a control owner")
		}
		if !g.localChannel.push(LocalTCPConn{timeCreated: nowMillis()}, nil) {
			t.Fatal("could not queue a waiting user")
		}
		time.Sleep(pairingTimeout / 2)
		s.countGeneration(ctx, &s.sessionCounter, 1)
		s.session(g, g.seat.client()).failed(nil, io.ErrClosedPipe)
		if len(repairs.wakeups()) != 1 {
			t.Fatal("carrier loss did not request a replacement")
		}
		time.Sleep(pairingTimeout / 4)

		peer, wire := net.Pipe()
		loop := s.control(g, ctx, func() {})
		loop.link = controlwire.Net(wire)
		loop.carrierRepairs = repairs
		done := make(chan struct{})
		go func() { defer close(done); loop.run() }()
		defer func() { cancel(); peer.Close(); <-done }()
		synctest.Wait()
		if len(repairs.wakeups()) != 0 {
			t.Fatal("control loop did not take the carrier repair")
		}
		select {
		case <-done:
			t.Fatal("carrier repair ended before the user's deadline")
		default:
		}
		time.Sleep(pairingTimeout/4 + time.Millisecond)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("carrier repair still held the writer past the user's original deadline")
		}
	})
}

func TestWSSMuxRepairsAnAdmittedCarrierThatClosesBeforeItsWorkerStarts(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	server.config.MaxSessions = 1
	g := server.newGen(server.run.context())
	repairs := newWSSMuxCarrierRepairs()
	if !g.seat.sit(g.ctx, func() {}, func() { g.carrierRepairs = repairs }, func(context.Context, func()) {}) {
		t.Fatal("could not install the control owner")
	}

	local, peer := net.Pipe()
	defer peer.Close()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	released := make(chan struct{})
	g.admissionSlots <- struct{}{}
	carrier, err := network.NewWatchedWSMuxSession(local, nil, cfg, smux.Client, func() {
		<-g.admissionSlots
		close(released)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer carrier.Close()
	if !enqueueMuxEntry(g.tunnelChannel, pooledMuxSession{
		Session: carrier, owner: g.seat.client(), admissionReleased: released,
	}) {
		t.Fatal("could not admit the data carrier")
	}
	// Complete the close before handleLoop picks up the admitted carrier.
	carrier.Close()
	const target = "127.0.0.1:8081"
	if !g.localChannel.push(LocalTCPConn{remoteAddr: target, timeCreated: nowMillis()}, nil) {
		t.Fatal("could not queue a waiting user")
	}

	done := make(chan struct{})
	go func() { defer close(done); server.handleLoop(g) }()
	defer func() { cancel(); <-done }()
	select {
	case <-repairs.wakeups():
	case <-time.After(time.Second):
		t.Fatal("the control owner received no request to replace its admitted carrier")
	}
	if count := atomic.LoadInt32(&server.sessionCounter); count != 0 || len(g.admissionSlots) != 0 {
		t.Fatalf("the lost carrier retained live capacity: %d carriers, %d slots", count, len(g.admissionSlots))
	}
	if queued, ok := g.localChannel.pop(); !ok || queued.remoteAddr != target {
		t.Fatal("repair removed the waiting user")
	}
}

func TestWSSMuxReplacementControlOnlyReceivesCurrentCarrierRepairs(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	g := s.newGen(s.run.context())
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})

	seat := func(previous context.Context) (*websocket.Conn, context.Context) {
		t.Helper()
		var conn *websocket.Conn
		for {
			connected, err := network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", "/channel",
				time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
			if err == nil {
				conn = connected
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("control handshake failed: %v", err)
			case <-time.After(10 * time.Millisecond):
			}
		}
		t.Cleanup(func() { conn.Close() })
		for {
			if owner := g.seat.client(); owner != previous && owner.Err() == nil {
				return conn, owner
			}
			select {
			case <-ctx.Done():
				t.Fatal("authenticated control channel never acquired the seat")
			case <-time.After(time.Millisecond):
			}
		}
	}

	_, oldOwner := seat(nil)
	oldCarrier := s.session(g, oldOwner)
	s.countGeneration(g.ctx, &s.sessionCounter, 1)
	replacement, newOwner := seat(oldOwner)
	if oldOwner.Err() == nil {
		t.Fatal("replacement did not cancel the old control peer")
	}

	oldCarrier.failed(nil, io.ErrClosedPipe)
	s.countGeneration(g.ctx, &s.sessionCounter, 1)
	s.session(g, newOwner).failed(nil, io.ErrClosedPipe)

	link := controlwire.WS(replacement)
	readRequests := func(want int, deadline time.Time) int {
		t.Helper()
		if err := link.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		count := 0
		for count < want {
			signal, err := link.Receive()
			if err != nil {
				var timeout net.Error
				if errors.As(err, &timeout) && timeout.Timeout() {
					return count
				}
				t.Fatalf("control peer failed while reading requests: %v", err)
			}
			if signal == utils.SG_Chan {
				count++
			}
		}
		return count
	}
	if readRequests(1, time.Now().Add(2*time.Second)) != 1 {
		t.Fatal("current carrier failure did not request a replacement")
	}
	if readRequests(1, time.Now().Add(150*time.Millisecond)) != 0 {
		t.Fatal("old carrier failure requested a connection from its replacement peer")
	}
}
