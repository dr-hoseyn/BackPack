package transport

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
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
	testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{queuedCarrier: true})
}

func TestWSSMuxReplacementRecoversDemandBeforeAnyCarrierOpens(t *testing.T) {
	t.Run("direct takeover", func(t *testing.T) {
		testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{})
	})
	t.Run("reconnect after loss", func(t *testing.T) {
		testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{disconnect: true})
	})
}

func TestWSSMuxReplacementRecoversDemandAfterInterruptedUpgrade(t *testing.T) {
	t.Run("failed HTTP upgrade", func(t *testing.T) {
		testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{pauseUpgrade: true, failUpgrade: true})
	})
	t.Run("upgraded carrier with a departed owner", func(t *testing.T) {
		testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{pauseUpgrade: true})
	})
}

func TestWSSMuxReplacementCancelsBlockedUpgradeResponse(t *testing.T) {
	testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{blockResponse: true})
}

func TestWSSMuxReplacementReplaysDemandWhileOldControlCloses(t *testing.T) {
	testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{holdControlClose: true})
}

func TestWSSMuxSameOwnerRecoversDemandAfterInterruptedUpgrade(t *testing.T) {
	for _, tt := range []struct {
		name      string
		unbounded bool
	}{
		{name: "bounded"},
		{name: "without a physical ceiling", unbounded: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			testWSSMuxReplacementRecoversWaitingDemand(t, wssMuxHandoffCase{
				pauseUpgrade: true, failUpgrade: true, keepOwner: true, unbounded: tt.unbounded,
			})
		})
	}
}

type wssMuxHandoffCase struct {
	queuedCarrier    bool
	disconnect       bool
	pauseUpgrade     bool
	blockResponse    bool
	failUpgrade      bool
	keepOwner        bool
	unbounded        bool
	holdControlClose bool
}

type wssMuxPausedUpgrade struct {
	http.ResponseWriter
	entered       chan<- struct{}
	resume        <-chan struct{}
	fail          bool
	blockResponse bool
}

func (w wssMuxPausedUpgrade) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if w.blockResponse {
		conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
		if err != nil {
			return nil, nil, err
		}
		return &wssMuxBlockedUpgradeResponse{
			Conn: conn, entered: w.entered, resume: w.resume, closed: make(chan struct{}),
		}, rw, nil
	}
	close(w.entered)
	<-w.resume
	if w.fail {
		return nil, nil, errors.New("test rejected the HTTP upgrade")
	}
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

type wssMuxBlockedUpgradeResponse struct {
	net.Conn
	entered chan<- struct{}
	resume  <-chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (c *wssMuxBlockedUpgradeResponse) Write([]byte) (int, error) {
	close(c.entered)
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	case <-c.resume:
		return 0, io.ErrClosedPipe
	}
}

func (c *wssMuxBlockedUpgradeResponse) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

type wssMuxHeldControlResponse struct {
	http.ResponseWriter
	started func()
	resume  <-chan struct{}
}

func (w wssMuxHeldControlResponse) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	return wssMuxHeldControlConn{Conn: conn, started: w.started, resume: w.resume}, rw, nil
}

type wssMuxHeldControlConn struct {
	net.Conn
	started func()
	resume  <-chan struct{}
}

func (c wssMuxHeldControlConn) Close() error {
	c.started()
	<-c.resume
	return c.Conn.Close()
}

func testWSSMuxReplacementRecoversWaitingDemand(t *testing.T, scenario wssMuxHandoffCase) {
	t.Helper()
	t.Setenv("BP_WSSMUX_DRAIN_PEERS", "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	if !scenario.unbounded {
		server.config.MaxSessions = 1
	}
	g := server.newGen(server.run.context())
	// Keep the admitted carrier in the ready queue until the seat changes.
	g.serving.Do(func() {})
	upgrading, resume := make(chan struct{}), make(chan struct{})
	finishUpgrade := sync.OnceFunc(func() { close(resume) })
	controlClosing, finishControlClose := make(chan struct{}), make(chan struct{})
	notifyControlClosing := sync.OnceFunc(func() { close(controlClosing) })
	handler := server.tunnelHTTPServer(g).Handler
	pause := scenario.pauseUpgrade || scenario.blockResponse
	var paused atomic.Bool
	var firstControl atomic.Bool
	listener := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pause && strings.HasPrefix(r.URL.Path, "/tunnel/") && paused.CompareAndSwap(false, true) {
			w = wssMuxPausedUpgrade{
				ResponseWriter: w, entered: upgrading, resume: resume,
				fail: scenario.failUpgrade, blockResponse: scenario.blockResponse,
			}
		}
		if scenario.holdControlClose && r.URL.Path == "/channel" && firstControl.CompareAndSwap(false, true) {
			w = wssMuxHeldControlResponse{ResponseWriter: w, started: notifyControlClosing, resume: finishControlClose}
		}
		handler.ServeHTTP(w, r)
	}))
	defer listener.Close()
	defer finishUpgrade()
	defer close(finishControlClose)
	dial := func(path string, opts ...network.WSDialOption) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, listener.Listener.Addr().String(), "", path,
			3*time.Second, time.Second, true, server.config.Token, config.WSSMUX, false, 1, 0, 0, 0, opts...)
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
	oldOwner := g.seat.client()
	if !server.forwarder(g).offer(LocalTCPConn{timeCreated: nowMillis()}) {
		t.Fatal("forwarded user was not queued")
	}
	readDemand(old)
	dialCarrier := func() (*websocket.Conn, error) {
		return dial("/tunnel", &network.WSMuxOptions{PoolSize: 1, ConfirmAdmission: true})
	}
	if scenario.queuedCarrier {
		carrier, err := dialCarrier()
		if err != nil {
			t.Fatal(err)
		}
		defer carrier.Close()
		if len(g.tunnelChannel) != 1 || len(g.admissionSlots) != 1 {
			t.Fatal("fixture did not leave the carrier queued with an admission slot")
		}
	}
	upgradeDone := make(chan error, 1)
	if pause {
		go func() {
			carrier, err := dialCarrier()
			if carrier != nil {
				carrier.Close()
			}
			upgradeDone <- err
		}()
		select {
		case <-upgrading:
		case <-ctx.Done():
			t.Fatal("data admission did not begin its HTTP upgrade")
		}
		if len(g.admissionSlots) != server.config.MaxSessions || len(g.tunnelChannel) != 0 {
			t.Fatal("fixture did not pause before submitting the carrier")
		}
	}
	if scenario.keepOwner {
		finishUpgrade()
		if err := <-upgradeDone; err == nil {
			t.Fatal("the deliberately interrupted upgrade succeeded")
		}
		readDemand(old)
		if len(g.admissionSlots) != 0 || !g.localChannel.hasPending() || g.seat.client() != oldOwner {
			t.Fatal("demand was not replayed for the same control owner after slot release")
		}
		return
	}

	if scenario.disconnect {
		old.Close()
		wait(func() bool { return !server.Running() })
	}
	replacement, err := dial("/channel")
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if scenario.holdControlClose {
		select {
		case <-controlClosing:
		case <-ctx.Done():
			t.Fatal("the old control socket did not begin closing")
		}
	}
	if scenario.pauseUpgrade {
		wait(func() bool { return g.seat.client() != oldOwner })
		finishUpgrade()
		if err := <-upgradeDone; err == nil {
			t.Fatal("a carrier from the previous peer was admitted")
		}
	}
	if scenario.blockResponse {
		select {
		case err := <-upgradeDone:
			if err == nil {
				t.Fatal("the old owner's blocked upgrade succeeded")
			}
		case <-time.After(time.Second):
			t.Fatal("replacing control left the old owner's upgrade blocked")
		}
	}
	readDemand(replacement)
	if len(g.admissionSlots) != 0 || !g.localChannel.hasPending() || atomic.LoadInt32(&server.streamCounter) != 1 {
		t.Fatal("replayed demand did not preserve the queued user and released slot")
	}
	if scenario.blockResponse {
		carrier, err := dialCarrier()
		if err != nil {
			t.Fatalf("the replacement could not use the reclaimed admission slot: %v", err)
		}
		defer carrier.Close()
	}
}

func TestWSSMuxSeatsReplacementWhileQueuedCarrierCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1, MaxSessions: 1}, silentLogger())
		g := server.newGen(server.run.context())
		vacate := func() { server.vacate(g) }
		run := func(context.Context, func()) {}
		if !g.seat.sit(g.ctx, vacate, func() {}, run) {
			t.Fatal("could not seat original owner")
		}
		owner := g.seat.client()

		raw, peer := net.Pipe()
		defer peer.Close()
		resume := make(chan struct{})
		finishClose := sync.OnceFunc(func() { close(resume) })
		defer finishClose()
		wire := &heldCarrierClose{Conn: raw, closing: make(chan struct{}), proceed: resume}
		g.admissionSlots <- struct{}{}
		released := make(chan struct{})
		cfg := smux.DefaultConfig()
		cfg.KeepAliveDisabled = true
		session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
			g.releaseAdmissionSlot(released)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			finishClose()
			_ = session.Close()
		}()
		var discarded atomic.Int32
		// Model the seat drain winning the race with the owner's callback.
		g.tunnelChannel <- pooledMuxSession{
			Session: session, owner: owner, admissionReleased: released,
			onDiscard: func() { discarded.Add(1) },
		}

		seated := make(chan bool, 1)
		go func() { seated <- g.seat.sit(g.ctx, vacate, func() {}, run) }()
		<-wire.closing
		synctest.Wait()
		select {
		case ok := <-seated:
			if !ok || g.seat.client() == owner || owner.Err() == nil {
				t.Fatal("control ownership did not transfer to the replacement")
			}
		default:
			t.Fatal("replacement could not take the seat during queued carrier close")
		}
		if got := len(g.admissionSlots); got != 1 {
			t.Fatalf("held carrier uses %d admission slots, want one", got)
		}

		finishClose()
		<-released
		synctest.Wait()
		if got := len(g.admissionSlots); got != 0 {
			t.Fatalf("closed carrier uses %d admission slots, want zero", got)
		}
		if got := discarded.Load(); got != 1 {
			t.Fatalf("discard hook called %d times, want one", got)
		}
	})
}

func TestWSSMuxReplaysWaitingUserAfterReplacedCarrierReleasesAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1, MaxSessions: 1}, silentLogger())
		g := server.newGen(server.run.context())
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
			g.releaseAdmissionSlot(released)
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
		// Its data upgrade reserves the last slot after the capacity signal.
		g.admissionSlots <- struct{}{}
		server.countGeneration(g.ctx, &server.sessionCounter, 1)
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
