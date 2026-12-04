package transport

import (
	"context"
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

type wssMuxBrokenOpen struct {
	*heldCarrierClose
}

func (*wssMuxBrokenOpen) Write([]byte) (int, error) {
	return 0, io.ErrUnexpectedEOF
}

func TestWSSMuxRequestsRepairAfterTheAdmissionSlotIsFree(t *testing.T) {
	t.Run("live control owner receives repair", func(t *testing.T) {
		testWSSMuxRepairAfterAdmission(t, false)
	})
	t.Run("replacement receives queued user demand", func(t *testing.T) {
		testWSSMuxRepairAfterAdmission(t, true)
	})
}

func TestWSSMuxReplacementRecoversDemandFromCarrierDiscardedBeforeStartup(t *testing.T) {
	testWSSMuxReplacementRecoversWaitingDemand(t, true, false)
}

func TestWSSMuxReplacementRecoversDemandBeforeAnyCarrierOpens(t *testing.T) {
	t.Run("direct takeover", func(t *testing.T) {
		testWSSMuxReplacementRecoversWaitingDemand(t, false, false)
	})
	t.Run("reconnect after loss", func(t *testing.T) {
		testWSSMuxReplacementRecoversWaitingDemand(t, false, true)
	})
}

func testWSSMuxReplacementRecoversWaitingDemand(t *testing.T, queueCarrier, disconnect bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	server := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	server.config.MaxSessions = 1
	g := server.newGen(server.run.context())
	// Keep the admitted carrier in the ready queue until the seat changes.
	g.serving.Do(func() {})
	server.start(g)
	t.Cleanup(func() {
		cancel()
		server.run.stop()
		server.Wait(context.Background())
	})
	dial := func(path string, opts ...network.WSDialOption) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, server.config.BindAddr, "", path,
			time.Second, time.Second, true, server.config.Token, config.WSSMUX, false, 1, 0, 0, 0, opts...)
	}
	wait := func(ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ready() {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for WSSMux state")
			}
			time.Sleep(time.Millisecond)
		}
	}
	readDemand := func(peer *websocket.Conn) {
		t.Helper()
		link := controlwire.WS(peer)
		if err := link.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		for {
			signal, err := link.Receive()
			if err != nil {
				t.Fatalf("no capacity request reached the control peer: %v", err)
			}
			if signal == utils.SG_Chan {
				return
			}
		}
	}
	var old *websocket.Conn
	wait(func() bool { old, _ = dial("/channel"); return old != nil })
	defer old.Close()
	wait(server.Running)
	if !server.forwarder(g).offer(LocalTCPConn{timeCreated: nowMillis()}) {
		t.Fatal("forwarded user was not queued")
	}
	readDemand(old)
	if queueCarrier {
		carrier, err := dial("/tunnel", &network.WSMuxOptions{PoolSize: 1, ConfirmAdmission: true})
		if err != nil {
			t.Fatal(err)
		}
		defer carrier.Close()
		if len(g.tunnelChannel) != 1 || len(g.admissionSlots) != 1 {
			t.Fatal("fixture did not leave the carrier queued with an admission slot")
		}
	}
	if disconnect {
		old.Close()
		wait(func() bool { return !server.Running() })
	}
	replacement, err := dial("/channel")
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	readDemand(replacement)
	if len(g.admissionSlots) != 0 || !g.localChannel.hasPending() || atomic.LoadInt32(&server.streamCounter) != 1 {
		t.Fatal("replayed demand did not preserve the queued user and released slot")
	}
}

func TestWSSMuxReplaysWaitingUserAfterReplacedCarrierReleasesAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1, MaxSessions: 1}, silentLogger())
		g := server.newGen(server.run.context())
		g.admissionSlots <- struct{}{}
		server.countGeneration(g.ctx, &server.sessionCounter, 1)

		raw, peer := net.Pipe()
		defer peer.Close()
		resume := make(chan struct{})
		finishClose := sync.OnceFunc(func() { close(resume) })
		defer finishClose()
		wire := &heldCarrierClose{Conn: raw, closing: make(chan struct{}), proceed: resume}
		released := make(chan struct{})
		cfg := smux.DefaultConfig()
		cfg.KeepAliveDisabled = true
		session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
			<-g.admissionSlots
			close(released)
		})
		if err != nil {
			t.Fatal(err)
		}

		owner, cancelOwner := context.WithCancel(g.ctx)
		defer cancelOwner()
		worker := server.session(g, owner)
		worker.repairPendingOnLoss = true
		worker.admissionReleased = released
		worker.draining = func() bool { return true }
		startControl := func(ctx context.Context) *atomic.Int32 {
			peer, wire := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			control := server.control(g, ctx, func() {})
			control.link = controlwire.Net(wire)
			go control.run()
			demand := new(atomic.Int32)
			go func() {
				for {
					signal, err := utils.ReceiveBinaryByte(peer)
					if err != nil {
						return
					}
					if signal == utils.SG_Chan {
						demand.Add(1)
					}
				}
			}()
			return demand
		}
		oldDemand := startControl(owner)
		if !server.forwarder(g).offer(LocalTCPConn{timeCreated: nowMillis()}) {
			t.Fatal("could not queue user")
		}
		// The old control peer already took this user's demand. The user
		// remains queued, even though its capacity request left the queue.
		synctest.Wait()
		if oldDemand.Load() != 1 || !g.localChannel.hasPending() {
			t.Fatal("the old peer did not receive the waiting user's request")
		}
		done := make(chan struct{})
		go func() { defer close(done); worker.run(session) }()
		synctest.Wait()
		cancelOwner()
		<-wire.closing
		replacementDemand := startControl(g.ctx)
		time.Sleep(time.Second)
		synctest.Wait()
		if replacementDemand.Load() != 0 {
			t.Fatal("user demand replayed before the carrier released admission")
		}
		finishClose()
		<-done
		synctest.Wait()
		if got := replacementDemand.Load(); got != 1 {
			t.Fatalf("replacement received %d capacity requests, want one", got)
		}
		if got := atomic.LoadInt32(&server.streamCounter); got != 1 {
			t.Fatalf("queued user counted %d times, want one", got)
		}
	})
}

func testWSSMuxRepairAfterAdmission(t *testing.T, replaceOwner bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	server.config.MaxSessions = 1
	g := server.newGen(server.run.context())
	g.admissionSlots <- struct{}{}
	server.countGeneration(g.ctx, &server.sessionCounter, 1)

	released := make(chan struct{})
	raw, peer := net.Pipe()
	defer peer.Close()
	resume := make(chan struct{})
	finishClose := sync.OnceFunc(func() { close(resume) })
	defer finishClose()
	wire := &wssMuxBrokenOpen{&heldCarrierClose{
		Conn: raw, closing: make(chan struct{}), proceed: resume,
	}}
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
		<-g.admissionSlots
		close(released)
	})
	if err != nil {
		t.Fatal(err)
	}

	owner, cancelOwner := context.WithCancel(g.ctx)
	defer cancelOwner()
	worker := server.session(g, owner)
	requests := make(chan struct{}, 2)
	worker.reqNewConn = requests
	worker.admissionReleased = released
	local, user := net.Pipe()
	defer user.Close()
	defer local.Close()
	if !worker.limits.acquire() {
		t.Fatal("could not reserve a user slot")
	}
	forward := portForwarder{muxQueue: g.localChannel, expireQueued: worker.dropLocal,
		queued: func() { worker.add(worker.streams, 1) },
	}
	if !forward.offer(LocalTCPConn{conn: local, remoteAddr: "127.0.0.1:8081", timeCreated: nowMillis()}) {
		t.Fatal("could not queue user")
	}
	done := make(chan struct{})
	go func() { defer close(done); worker.run(session) }()
	select {
	case <-wire.closing:
	case <-ctx.Done():
		t.Fatal("the failed carrier did not start closing")
	}
	select {
	case <-requests:
		t.Fatal("replacement requested while the old carrier still holds admission")
	case <-time.After(100 * time.Millisecond):
	}
	var replacement net.Conn
	readDemand := func(peer net.Conn, wait time.Duration) bool {
		t.Helper()
		if err := peer.SetReadDeadline(time.Now().Add(wait)); err != nil {
			t.Fatal(err)
		}
		for {
			signal, err := utils.ReceiveBinaryByte(peer)
			if err != nil {
				return false
			}
			if signal == utils.SG_Chan {
				return true
			}
		}
	}
	if replaceOwner {
		cancelOwner()
		newOwner, stopReplacement := context.WithCancel(g.ctx)
		defer stopReplacement()
		peer, wire := net.Pipe()
		replacement = peer
		defer peer.Close()
		control := server.control(g, newOwner, func() {})
		control.link = controlwire.Net(wire)
		go control.run()
		if readDemand(peer, 20*time.Millisecond) {
			t.Fatal("replacement received demand before the physical slot was free")
		}
	}
	finishClose()
	if !replaceOwner {
		select {
		case <-requests:
			select {
			case <-released:
			default:
				t.Fatal("replacement requested before the admission slot was released")
			}
		case <-ctx.Done():
			t.Fatal("no repair was requested after the admission slot opened")
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("failed worker did not exit")
	}
	if len(requests) != 0 {
		t.Fatal("failed worker sent an extra repair")
	}
	select {
	case <-released:
	case <-ctx.Done():
		t.Fatal("the carrier never released its admission slot")
	}
	if replacement != nil && !readDemand(replacement, 500*time.Millisecond) {
		t.Fatal("replacement did not receive queued user demand")
	}
	if count := atomic.LoadInt32(&server.streamCounter); count != 1 {
		t.Fatalf("requeued user counted %d times, want one", count)
	}
	select {
	case g.admissionSlots <- struct{}{}:
		<-g.admissionSlots
	default:
		t.Fatal("replacement could not reserve the released admission slot")
	}
	queued, ok := g.localChannel.pop()
	if !ok || queued.conn != local || !queued.pairing.claim() {
		t.Fatal("carrier repair lost its queued user")
	}
	worker.dropLocal(queued)
}
