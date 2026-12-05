package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

// Pass the SYN to the peer and fail while announcing the destination.
type wssMuxBrokenAnnouncement struct {
	net.Conn
	writes atomic.Int32
}

func (c *wssMuxBrokenAnnouncement) Write(p []byte) (int, error) {
	if c.writes.Add(1) > 1 {
		return 0, io.ErrUnexpectedEOF
	}
	return c.Conn.Write(p)
}

func TestWSSMuxAvoidsACarrierWhileItsWriterIsStalled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 4}, silentLogger())
	g := s.newGen(ctx)
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	start := func(wire, peerWire net.Conn, ready int) (*smux.Session, *smux.Session) {
		t.Helper()
		progress := new(network.MuxWriteProgress)
		session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, nil, progress)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { session.Close() })
		peer, err := smux.Server(peerWire, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { peer.Close() })
		s.startCarrier(g, pooledMuxSession{Session: session, owner: ctx, muxProgress: progress})
		eventually(t, time.Second, func() bool {
			g.localChannel.mu.Lock()
			defer g.localChannel.mu.Unlock()
			return len(g.localChannel.readyWaiters) == ready
		}, "carrier did not join the ready queue")
		return session, peer
	}

	wire, peerWire := net.Pipe()
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	held := &wssMuxHeldWriter{Conn: wire, blocked: make(chan struct{}), resume: resume}
	first, firstPeer := start(held, peerWire, 1)
	g.localChannel.mu.Lock()
	firstWaiter := g.localChannel.readyWaiters[0]
	g.localChannel.mu.Unlock()
	healthy, healthyPeer := net.Pipe()
	_, spare := start(healthy, healthyPeer, 2)
	active, err := first.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	activePeer, err := firstPeer.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	held.stall.Store(true)
	writeDone := make(chan error, 1)
	go func() {
		_, err := active.Write([]byte("already relaying"))
		writeDone <- err
	}()
	<-held.blocked
	time.Sleep(slowMuxOpenDelay / 2)

	user := offerDrainTestUser(t, s, g, nowMillis())
	checkDrainTestRelay(t, user, acceptDrainTestUser(t, spare))
	g.localChannel.mu.Lock()
	remainedReady := firstWaiter.readySince != 0
	g.localChannel.mu.Unlock()
	if !remainedReady {
		t.Fatal("fresh user was sent to the stalled writer before reaching the healthy carrier")
	}

	release()
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	var payload [len("already relaying")]byte
	if _, err := io.ReadFull(activePeer, payload[:]); err != nil || string(payload[:]) != "already relaying" {
		t.Fatalf("existing stream received %q, error %v", payload, err)
	}
	user = offerDrainTestUser(t, s, g, nowMillis())
	checkDrainTestRelay(t, user, acceptDrainTestUser(t, firstPeer))
}

type wssMuxHeldWriter struct {
	net.Conn
	stall   atomic.Bool
	blocked chan struct{}
	resume  <-chan struct{}
}

func TestWSSMuxRechecksWriterBeforeTakingSelectedUser(t *testing.T) {
	for _, tc := range []struct {
		name         string
		interactive  bool
		reserveSpare bool
		stallSpare   bool
		wantSpare    bool
	}{
		{name: "healthy sibling", wantSpare: true},
		{name: "both writers stalled", stallSpare: true},
		{name: "ordinary request preserves reserve", reserveSpare: true},
		{name: "interactive request falls back to ordinary carrier", interactive: true, wantSpare: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(4)
			selectedStalled := false
			selected := wsMuxWaiter(0, func() int {
				if selectedStalled {
					return 128
				}
				return 0
			})
			selected.writerStalled = func() bool { return selectedStalled }
			spare := wsMuxWaiter(0, func() int {
				if tc.stallSpare {
					return 128
				}
				return 0
			})
			spare.writerStalled = func() bool { return tc.stallSpare }
			const interactivePort = 9001
			port := 9002
			if tc.interactive || tc.reserveSpare {
				q.interactive = &muxInteractiveQueue{port: interactivePort}
				if tc.reserveSpare {
					q.interactive.setReserved(spare)
				} else {
					port = interactivePort
					q.interactive.setReserved(selected)
				}
			}
			q.wait(selected)
			q.wait(spare)
			local := LocalTCPConn{conn: wsMuxEntryConn{port: port}, timeCreated: nowMillis()}
			if !q.push(local, nil) || q.selected != selected {
				t.Fatal("first worker did not win the initial ranking")
			}
			<-selected.ready
			selectedStalled = true
			got, ok := q.popFor(selected)
			if tc.wantSpare {
				if ok || q.selected != spare || selected.readySince == 0 {
					t.Fatal("expected to move the pending user to the healthy sibling")
				}
				got, ok = q.popFor(spare)
			}
			if !ok || got.conn != local.conn || got.timeCreated != local.timeCreated || q.depth() != 0 {
				t.Fatal("queued user was not delivered exactly once with its original timestamp")
			}
		})
	}
}

func (c *wssMuxHeldWriter) Write(p []byte) (int, error) {
	if c.stall.CompareAndSwap(true, false) {
		close(c.blocked)
		<-c.resume
	}
	return c.Conn.Write(p)
}

func TestWSSMuxRepairsCarrierLostWhileAnnouncingQueuedUser(t *testing.T) {
	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", t.Context())
	g := server.newGen(server.run.context())
	server.countGeneration(g.ctx, &server.sessionCounter, 1)
	owner, cancel := context.WithCancel(g.ctx)
	defer cancel()
	worker := server.session(g, owner)
	worker.repairPendingOnLoss = true
	requests := make(chan struct{}, 2)
	worker.reqNewConn = requests

	// Use a real watched smux session. In this fixture the client reads the
	// SYN but cannot receive a target because the underlying write fails.
	raw, peer := net.Pipe()
	defer peer.Close()
	wire := &wssMuxBrokenAnnouncement{Conn: raw}
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	go io.Copy(io.Discard, peer)

	local, user := net.Pipe()
	defer user.Close()
	defer local.Close()
	if !worker.limits.acquire() {
		t.Fatal("could not reserve a user slot")
	}
	// Reserve counts like the forwarder, without queuing a fresh growth
	// signal ahead of the carrier repair we want to observe.
	forward := portForwarder{muxQueue: g.localChannel, expireQueued: worker.dropLocal,
		queued: func() { worker.add(worker.streams, 1) },
	}
	const target = "127.0.0.1:8081"
	if !forward.offer(LocalTCPConn{conn: local, remoteAddr: target, timeCreated: nowMillis()}) {
		t.Fatal("could not queue user")
	}
	done := make(chan struct{})
	go func() { defer close(done); worker.run(session) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit after the carrier failure")
	}

	if wire.writes.Load() != 2 || owner.Err() != nil {
		t.Fatal("fixture did not reach the failed announcement with a live control owner")
	}
	if got := len(requests); got != 1 {
		t.Fatalf("carrier repair requests = %d, want 1 while the user is still waiting", got)
	}
	if sessions, users := atomic.LoadInt32(worker.sessions), atomic.LoadInt32(worker.streams); sessions != 0 || users != 1 {
		t.Fatalf("counts after repair request: %d carriers and %d users, want 0 and 1", sessions, users)
	}
	queued, ok := g.localChannel.pop()
	if !ok || queued.conn != local || queued.remoteAddr != target || !queued.pairing.claim() {
		t.Fatal("the failed carrier did not return the same live user to the queue")
	}
	worker.dropLocal(queued)
}

func TestWSSMuxChecksQueuedDemandAfterTheLostCarrierReleasesAdmission(t *testing.T) {
	for _, tt := range []struct {
		name      string
		drain     bool
		late      bool
		wantDials int
	}{
		{name: "user still waiting", wantDials: 1},
		{name: "user arrived while admission was held", late: true, wantDials: 1},
		{name: "sibling served user while admission was held", drain: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", t.Context())
				g := server.newGen(server.run.context())
				server.countGeneration(g.ctx, &server.sessionCounter, 1)
				worker := server.session(g, g.ctx)
				worker.repairPendingOnLoss = true
				requests := make(chan struct{}, 2)
				worker.reqNewConn = requests
				worker.draining = func() bool { return true }

				raw, peer := net.Pipe()
				defer peer.Close()
				resume := make(chan struct{})
				finishClose := sync.OnceFunc(func() { close(resume) })
				defer finishClose()
				wire := &heldCarrierClose{Conn: raw, closing: make(chan struct{}), proceed: resume}
				released := make(chan struct{})
				worker.admissionReleased = released
				cfg := smux.DefaultConfig()
				cfg.KeepAliveDisabled = true
				session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
					close(released)
				})
				if err != nil {
					t.Fatal(err)
				}

				done := make(chan struct{})
				go func() { defer close(done); worker.run(session) }()
				synctest.Wait()
				queueUser := func() {
					if !g.localChannel.push(LocalTCPConn{timeCreated: nowMillis()}, nil) {
						t.Fatal("could not queue user")
					}
				}
				if !tt.late {
					queueUser()
				}
				go session.Close()
				<-wire.closing
				synctest.Wait()
				if got := atomic.LoadInt32(&server.sessionCounter); got != 1 {
					t.Fatalf("count while the lost carrier still held admission = %d, want 1", got)
				}
				if got := len(requests); got != 0 {
					t.Fatalf("got %d repairs before admission was released", got)
				}

				if tt.late {
					queueUser()
				}
				if tt.drain {
					if _, ok := g.localChannel.pop(); !ok {
						t.Fatal("the queued user was unavailable to a sibling")
					}
				}
				finishClose()
				<-done
				if got := len(requests); got != tt.wantDials {
					t.Fatalf("got %d repairs after admission was released, want %d", got, tt.wantDials)
				}
			})
		})
	}
}

func TestWSSMuxCountsLateUserDemandWhileLostCarrierFinishesRelayCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	s.config.MuxCon = 4
	g := s.newGen(s.run.context())
	s.countGeneration(g.ctx, &s.sessionCounter, 2)
	worker := s.session(g, g.ctx)
	worker.repairPendingOnLoss = true

	wire, peer := net.Pipe()
	defer peer.Close()
	released := make(chan struct{})
	worker.admissionReleased = released
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
		close(released)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	remote, err := smux.Server(peer, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()

	local, user := net.Pipe()
	defer user.Close()
	relayClosing, resumeRelay := make(chan struct{}), make(chan struct{})
	relayStartedClosing := sync.OnceFunc(func() { close(relayClosing) })
	finishRelay := sync.OnceFunc(func() { close(resumeRelay) })
	defer finishRelay()
	relay := &heldWSSMuxRelayClose{Conn: local, beforeClose: func() {
		relayStartedClosing()
		<-resumeRelay
	}}
	if !worker.limits.acquire() {
		t.Fatal("could not reserve a user slot")
	}
	forward := s.forwarder(g)
	const target = "127.0.0.1:8081"
	if !forward.offer(LocalTCPConn{conn: relay, remoteAddr: target, timeCreated: nowMillis()}) {
		t.Fatal("could not queue the first user")
	}
	done := make(chan struct{})
	go func() { defer close(done); worker.run(session) }()
	_ = remote.SetDeadline(time.Now().Add(time.Second))
	stream, err := remote.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.SetReadDeadline(time.Now().Add(time.Second))
	if got, err := utils.ReceiveBinaryString(stream); err != nil || got != target {
		t.Fatalf("destination = %q, err = %v", got, err)
	}
	// Wait for user data to cross before closing the carrier. Reading its
	// destination alone can race with the server starting the relay.
	if err := stream.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("ready")); err != nil {
		t.Fatal(err)
	}
	if err := user.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var ready [5]byte
	if _, err := io.ReadFull(user, ready[:]); err != nil || string(ready[:]) != "ready" {
		t.Fatalf("first user relay received %q, err = %v", ready, err)
	}

	go session.Close()
	for _, stage := range []<-chan struct{}{released, relayClosing} {
		select {
		case <-stage:
		case <-ctx.Done():
			t.Fatal("carrier or its relay did not begin shutdown")
		}
	}
	for atomic.LoadInt32(&s.sessionCounter) != 1 {
		select {
		case <-ctx.Done():
			t.Fatal("released carrier was still counted while its relay was closing")
		case <-time.After(time.Millisecond):
		}
	}
	if g.localChannel.hasPending() {
		t.Fatal("fixture had demand before the late user arrived")
	}

	controlPeer, controlWire := net.Pipe()
	control := s.control(g, ctx, func() {})
	control.link = controlwire.Net(controlWire)
	control.beat = maxLivenessBeat
	control.idleTimeout = maxLivenessBeat
	controlDone := make(chan struct{})
	go func() { defer close(controlDone); control.run() }()
	defer func() { controlPeer.Close(); cancel(); <-controlDone }()

	assertNoControlSignal := func() {
		t.Helper()
		if err := controlPeer.SetReadDeadline(time.Now().Add(25 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if signal, err := utils.ReceiveBinaryByte(controlPeer); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("unexpected control signal %d, err = %v", signal, err)
		}
	}
	assertNoControlSignal()

	// The lost carrier released admission. A new demand must see one
	// available carrier even while the old user relay holds its quota.
	if !forward.offer(LocalTCPConn{remoteAddr: target, timeCreated: nowMillis()}) {
		t.Fatal("could not queue the late user")
	}
	if signal := readSignal(t, controlPeer, time.Second); signal != utils.SG_Chan {
		t.Fatalf("signal for the late user = %d, want SG_Chan", signal)
	}
	assertNoControlSignal()
	queued, ok := g.localChannel.pop()
	if !ok || !queued.pairing.claim() {
		t.Fatal("late user did not stay queued while the relay was closing")
	}
	worker.dropLocal(queued)
	finishRelay()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("lost carrier worker did not finish")
	}
	if got := atomic.LoadInt32(&s.sessionCounter); got != 1 {
		t.Fatalf("count after relay cleanup = %d, want the remaining carrier", got)
	}
}

type heldWSSMuxRelayClose struct {
	net.Conn
	beforeClose func()
}

func (c *heldWSSMuxRelayClose) Close() error {
	c.beforeClose()
	return c.Conn.Close()
}
