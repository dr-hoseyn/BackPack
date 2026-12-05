package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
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

func TestWSSMuxStalledOpenRequestsCapacityWhenItCanFit(t *testing.T) {
	for _, tt := range []struct {
		name               string
		full               bool
		interactiveReserve bool
		fullRequestQueue   bool
		requestDisplaced   bool
		udp                bool
	}{
		{name: "free physical slot"},
		{name: "slot opens after the first check", full: true},
		{name: "capacity queue frees its slot", fullRequestQueue: true},
		{name: "a newer deadline displaces the request", requestDisplaced: true},
		{name: "only the interactive reserve is ready", interactiveReserve: true},
		{name: "a UDP flow waiting for SYN", udp: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g := newDrainTestGeneration(t)
			other := netip.MustParseAddrPort("127.0.0.1:10002")
			if tt.interactiveReserve {
				queue := g.localChannel
				queue.mu.Lock()
				queue.interactive = &muxInteractiveQueue{port: 9001}
				queue.mu.Unlock()
				startDrainTestCarrier(t, s, g, other, nil)
				eventually(t, time.Second, func() bool {
					queue.mu.Lock()
					defer queue.mu.Unlock()
					return queue.interactive.reserved != nil
				}, "interactive carrier did not become ready")
			} else {
				// Model a worker already opening another user. Its carrier
				// contributes to the normal estimate without being ready.
				g.admissionSlots <- struct{}{}
				s.countCarrier(g, other, 1)
			}
			if tt.full {
				g.admissionSlots <- struct{}{}
			}

			address := netip.MustParseAddrPort("127.0.0.1:10001")
			stalled, started := startStalledWSSMuxTestCarrier(t, s, g, address)
			if tt.interactiveReserve {
				queue := g.localChannel
				eventually(t, time.Second, func() bool {
					queue.mu.Lock()
					defer queue.mu.Unlock()
					return len(queue.readyWaiters) == 2 && queue.interactive.hasOrdinaryCarrier()
				}, "ordinary carrier did not become ready")
			}
			created := nowMillis()
			var checkRelay func(*smux.Session)
			if tt.udp {
				checkRelay = offerStalledWSSMuxTestDatagram(t, s, g, created)
			} else {
				user := offerDrainTestUser(t, s, g, created)
				checkRelay = func(peer *smux.Session) {
					checkDrainTestRelay(t, user, acceptDrainTestUser(t, peer))
				}
			}
			if _, ok := g.capacityRequests.take(); ok {
				t.Fatal("fixture requested capacity before the stream open stalled")
			}
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("the carrier did not begin opening a stream")
			}
			if tt.full {
				select {
				case <-g.capacityRequests.wakeups():
					t.Fatal("the server requested another carrier at the physical ceiling")
				case <-time.After(slowMuxOpenDelay + 50*time.Millisecond):
				}
				g.releaseAdmissionSlot(nil)
			}
			if tt.fullRequestQueue {
				newer := created + 1
				g.capacityRequests.offer(newer + pairingTimeout.Milliseconds())
				time.Sleep(slowMuxOpenDelay + 50*time.Millisecond)
				waitDrainCapacity(t, g, newer)
			}
			if tt.requestDisplaced {
				for _, newer := range []int64{created + 1, created + 2} {
					// Observe the hint without removing it, then replace it
					// while the sole control-queue slot is still occupied.
					select {
					case <-g.capacityRequests.wakeups():
					case <-time.After(time.Second):
						t.Fatal("the stalled open did not request capacity")
					}
					g.capacityRequests.offer(newer + pairingTimeout.Milliseconds())
					waitDrainCapacity(t, g, newer)
				}
			}

			waitDrainCapacity(t, g, created)
			_, peer := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), nil)
			checkRelay(peer)
			if stalled.IsClosed() {
				t.Fatal("the stalled open closed the original shared carrier")
			}
			if _, ok := g.capacityRequests.take(); ok {
				t.Fatal("the stalled open requested more than one replacement")
			}
		})
	}
}

func TestWSSMuxRetriesSpareCapacityAfterAnAbortedUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	s.config.MaxSessions, s.config.MuxCon = 3, 8
	g := s.newGen(s.run.context())
	g.serving.Do(func() {})
	entered, resume := make(chan struct{}), make(chan struct{})
	close(resume)
	handler := s.tunnelHTTPServer(g).Handler
	listener := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/tunnel/") {
			w = wssMuxPausedUpgrade{ResponseWriter: w, entered: entered, resume: resume, fail: true}
		}
		handler.ServeHTTP(w, r)
	}))
	defer listener.Close()
	dial := func(path string) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, listener.Listener.Addr().String(), "", path,
			time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
	}
	control, err := dial("/channel")
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	eventually(t, time.Second, s.Running, "the control owner was not installed")
	requests := make(chan struct{}, 2)
	go func() {
		link := controlwire.WS(control)
		for {
			signal, err := link.Receive()
			if err != nil {
				return
			}
			if signal == utils.SG_Chan {
				select {
				case requests <- struct{}{}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	readCapacity := func() {
		t.Helper()
		select {
		case <-requests:
		case <-time.After(time.Second):
			t.Fatal("no spare capacity request reached the active control peer")
		}
	}

	// A second busy carrier makes the initial stream-count estimate sufficient.
	g.admissionSlots <- struct{}{}
	s.countCarrier(g, netip.MustParseAddrPort("127.0.0.1:10002"), 1)
	stalled, started := startStalledWSSMuxTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10001"))
	user := offerDrainTestUser(t, s, g, nowMillis())
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("the stalled carrier did not begin opening a stream")
	}
	readCapacity()
	select {
	case <-requests:
		t.Fatal("a sent request was repeated before an upgrade failed")
	case <-time.After(slowMuxOpenDelay + 50*time.Millisecond):
	}
	if conn, err := dial("/tunnel"); err == nil {
		conn.Close()
		t.Fatal("the intentionally broken upgrade succeeded")
	}
	select {
	case <-entered:
	default:
		t.Fatal("the failed dial did not get as far as reserving a physical slot")
	}
	readCapacity()

	wire, peer := net.Pipe()
	defer peer.Close()
	startWSSMuxTestCarrierOnWire(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), wire)
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	replacement, err := smux.Server(peer, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	checkDrainTestRelay(t, user, acceptDrainTestUser(t, replacement))
	if stalled.IsClosed() {
		t.Fatal("retrying the spare request closed the original carrier")
	}
}

func TestWSSMuxWithdrawsTheSpareRequestAfterPairing(t *testing.T) {
	for _, tt := range []struct {
		name        string
		failedWrite bool
	}{
		{name: "still queued"},
		{name: "failed control write", failedWrite: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g := newDrainTestGeneration(t)
			g.admissionSlots <- struct{}{}
			s.countCarrier(g, netip.MustParseAddrPort("127.0.0.1:10002"), 1)
			_, started := startStalledWSSMuxTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10001"))
			created := nowMillis()
			user := offerDrainTestUser(t, s, g, created)
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("the carrier did not begin opening a stream")
			}
			select {
			case <-g.capacityRequests.wakeups():
			case <-time.After(time.Second):
				t.Fatal("the stalled open did not request capacity")
			}

			control := &wssMuxControlCapacity{queue: g.capacityRequests}
			deadline := created + pairingTimeout.Milliseconds()
			if tt.failedWrite {
				if got, ok := control.take(); !ok || got != deadline {
					t.Fatalf("capacity deadline = %d, present = %t, want %d", got, ok, deadline)
				}
			}
			_, peer := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), nil)
			checkDrainTestRelay(t, user, acceptDrainTestUser(t, peer))

			if tt.failedWrite {
				control.restore(deadline)
			}
			if got, ok := g.capacityRequests.take(); ok {
				t.Fatalf("a paired user still has queued capacity with deadline %d", got)
			}
		})
	}
}

func TestWSSMuxAStalledReplacementCanHandOff(t *testing.T) {
	for _, tt := range []struct {
		name         string
		announcement bool
	}{
		{name: "stream open"},
		{name: "target announcement", announcement: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g := newDrainTestGeneration(t)
			first, firstStarted := startStalledWSSMuxTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10001"))
			user := offerDrainTestUser(t, s, g, nowMillis())
			select {
			case <-firstStarted:
			case <-time.After(time.Second):
				t.Fatal("the first carrier did not start opening the stream")
			}

			address := netip.MustParseAddrPort("127.0.0.1:10002")
			var second *smux.Session
			if tt.announcement {
				local, unread := net.Pipe()
				t.Cleanup(func() { unread.Close() })
				second = startWSSMuxTestCarrierOnWire(t, s, g, address, local)
				unread.SetReadDeadline(time.Now().Add(time.Second))
				// Consume the SYN and target frame headers, leaving the
				// target payload blocked in the shared writer.
				var headers [2 * 8]byte
				if _, err := io.ReadFull(unread, headers[:]); err != nil {
					t.Fatalf("the replacement did not start announcing the destination: %v", err)
				}
			} else {
				var secondStarted <-chan struct{}
				second, secondStarted = startStalledWSSMuxTestCarrier(t, s, g, address)
				select {
				case <-secondStarted:
				case <-time.After(time.Second):
					t.Fatal("the replacement did not start opening the stream")
				}
			}

			_, peer := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), nil)
			peer.SetDeadline(time.Now().Add(time.Second))
			stream, err := peer.AcceptStream()
			if err != nil {
				t.Fatalf("the healthy carrier did not receive the stalled replacement's user: %v", err)
			}
			t.Cleanup(func() { stream.Close() })
			stream.SetReadDeadline(time.Now().Add(time.Second))
			if got, err := utils.ReceiveBinaryString(stream); err != nil || got != drainTestTarget {
				t.Fatalf("destination on the healthy carrier = %q, err = %v", got, err)
			}
			checkDrainTestRelay(t, user, stream)
			if first.IsClosed() || second.IsClosed() {
				t.Fatal("the handoffs closed a shared carrier")
			}
		})
	}
}

func TestWSSMuxLimitsSlowHandoffsAndKeepsTheOriginalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newBalancedMuxLocalQueue(4)
		q.retrySlowOpen = true
		expiredAt := make(chan int64, 1)
		forward := portForwarder{
			muxQueue: q,
			expireQueued: func(LocalTCPConn) {
				expiredAt <- nowMillis()
			},
		}
		created := nowMillis()
		if !forward.offer(LocalTCPConn{timeCreated: created}) {
			t.Fatal("could not admit the test user")
		}
		for attempt := range 3 {
			carrier := wsMuxWaiter(0, nil)
			q.wait(carrier)
			if attempt > 0 {
				time.Sleep(slowMuxOpenDelay)
				synctest.Wait()
			}
			select {
			case <-carrier.ready:
			default:
				t.Fatalf("carrier %d did not receive the user", attempt+1)
			}
			local, ok := q.popFor(carrier)
			if !ok || local.timeCreated != created || !local.pairing.startOpen(local.timeCreated) {
				t.Fatalf("carrier %d lost the user's original admission", attempt+1)
			}
		}

		fourth := wsMuxWaiter(0, nil)
		q.wait(fourth)
		deadline := created + pairingTimeout.Milliseconds()
		time.Sleep(time.Until(time.UnixMilli(deadline)))
		synctest.Wait()
		select {
		case <-fourth.ready:
			t.Fatal("the stalled open exceeded two handoffs")
		default:
		}
		select {
		case got := <-expiredAt:
			if got != deadline {
				t.Fatalf("the user expired at %d, want the original deadline %d", got, deadline)
			}
		default:
			t.Fatal("the user outlived the original deadline")
		}
	})
}

func TestWSSMuxStalledUsersWithTheSameDeadlineRequestIndependentCapacity(t *testing.T) {
	t.Setenv("BP_WSSMUX_DRAIN_PEERS", "")
	t.Setenv("BP_WSSMUX_INTERACTIVE_PORT", "")
	t.Setenv("BP_WSSMUX_TRACE_PORT", "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1, MaxSessions: 6}, silentLogger())
	g := s.newGen(s.run.context())
	g.drain = &wsMuxDrain{liveByPeer: make(map[netip.AddrPort]int32)}
	if !g.seat.sit(g.ctx, func() {}, func() {}, func(context.Context, func()) {}) {
		t.Fatal("could not install the control owner")
	}

	// Two other occupied carriers contribute to the initial estimate.
	for range 2 {
		g.admissionSlots <- struct{}{}
		s.countCarrier(g, netip.AddrPort{}, 1)
	}
	first, firstStarted := startStalledWSSMuxTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10001"))
	second, secondStarted := startStalledWSSMuxTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10002"))
	forward := s.forwarder(g)
	hinted := make(chan struct{}, 2)
	requestSlowCapacity := forward.requestSlowCapacity
	forward.requestSlowCapacity = func(created int64) *muxCapacityHint {
		hint := requestSlowCapacity(created)
		if hint != nil {
			hinted <- struct{}{}
		}
		return hint
	}
	created := nowMillis()
	var users [2]net.Conn
	for i := range users {
		local, user := net.Pipe()
		t.Cleanup(func() { local.Close(); user.Close() })
		if !s.limits.acquire() || !forward.offer(LocalTCPConn{conn: local, remoteAddr: drainTestTarget, timeCreated: created}) {
			t.Fatal("could not admit a stalled user")
		}
		users[i] = user
	}
	for _, started := range []<-chan struct{}{firstStarted, secondStarted} {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("both stream opens must reach their stalled carrier")
		}
	}

	// Both hints must be pending before the control queue is drained.
	for range users {
		select {
		case <-hinted:
		case <-time.After(time.Second):
			t.Fatal("a stalled open did not request capacity")
		}
	}
	for user := range users {
		deadline, ok := g.capacityRequests.take()
		if !ok || deadline != created+pairingTimeout.Milliseconds() {
			t.Fatalf("capacity request %d = %d, present = %t", user+1, deadline, ok)
		}
	}
	if _, ok := g.capacityRequests.take(); ok {
		t.Fatal("the fixture generated more than two capacity requests")
	}
	select {
	case <-hinted:
		t.Fatal("a stalled open requested replacement twice")
	case <-time.After(slowMuxOpenDelay + 50*time.Millisecond):
	}
	if first.IsClosed() || second.IsClosed() {
		t.Fatal("requesting replacements closed a stalled carrier")
	}

	_, firstSpare := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), nil)
	_, secondSpare := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10004"), nil)
	const reply = "replacement"
	for _, spare := range []*smux.Session{firstSpare, secondSpare} {
		stream := acceptDrainTestUser(t, spare)
		if _, err := stream.Write([]byte(reply)); err != nil {
			t.Fatal(err)
		}
	}
	for _, user := range users {
		user.SetReadDeadline(time.Now().Add(time.Second))
		got := make([]byte, len(reply))
		if _, err := io.ReadFull(user, got); err != nil || string(got) != reply {
			t.Fatalf("replacement relay got %q, err = %v", got, err)
		}
	}
}

func startStalledWSSMuxTestCarrier(t *testing.T, s *WsMuxTransport, g *wsMuxGen, addr netip.AddrPort) (*smux.Session, <-chan struct{}) {
	t.Helper()
	local, unread := net.Pipe()
	t.Cleanup(func() { unread.Close() })
	wire := &muxWriteObserved{Conn: local, started: make(chan struct{})}
	return startWSSMuxTestCarrierOnWire(t, s, g, addr, wire), wire.started
}

func startWSSMuxTestCarrierOnWire(t *testing.T, s *WsMuxTransport, g *wsMuxGen, addr netip.AddrPort, wire net.Conn) *smux.Session {
	t.Helper()
	g.admissionSlots <- struct{}{}
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	released := make(chan struct{})
	session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
		g.releaseAdmissionSlot(released)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	s.startCarrier(g, pooledMuxSession{
		Session: session, owner: g.seat.client(), drainPeer: addr,
		admissionReleased: released,
	})
	return session
}

func offerStalledWSSMuxTestDatagram(t *testing.T, s *WsMuxTransport, g *wsMuxGen, created int64) func(*smux.Session) {
	t.Helper()
	fw := testForwarder(t, drainTestTarget)
	user, err := net.Dial("udp4", fw.conn.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { user.Close() })
	const request = "first datagram"
	forward := s.forwarder(g)
	if !fw.deliver(user.LocalAddr().(*net.UDPAddr).AddrPort(), []byte(request), func(flow net.Conn, target string) bool {
		if !s.limits.acquire() {
			t.Fatal("could not reserve the UDP flow quota")
		}
		if !forward.offer(LocalTCPConn{conn: s.limits.wrap(g.ctx, flow), remoteAddr: target, timeCreated: created}) {
			t.Fatal("could not queue the UDP flow")
		}
		return true
	}) {
		t.Fatal("could not deliver the first datagram")
	}
	return func(peer *smux.Session) {
		peer.SetDeadline(time.Now().Add(time.Second))
		stream, err := peer.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stream.Close() })
		stream.SetDeadline(time.Now().Add(time.Second))
		if target, err := utils.ReceiveBinaryString(stream); err != nil || target != network.MarkUDP(drainTestTarget) {
			t.Fatalf("UDP target = %q, err = %v", target, err)
		}
		buf := make([]byte, 64)
		if n, err := network.ReadDatagram(stream, buf); err != nil || string(buf[:n]) != request {
			t.Fatalf("UDP request = %q, err = %v", buf[:n], err)
		}
		const response = "datagram reply"
		if err := network.WriteDatagram(stream, []byte(response)); err != nil {
			t.Fatal(err)
		}
		user.SetReadDeadline(time.Now().Add(time.Second))
		if n, err := user.Read(buf); err != nil || string(buf[:n]) != response {
			t.Fatalf("UDP reply = %q, err = %v", buf[:n], err)
		}
	}
}

func TestWSSMuxSlowOpenNeedsAReadyCarrierBeyondPendingAssignments(t *testing.T) {
	for _, tt := range []struct {
		name      string
		firstPort int
		retryPort int
	}{
		{name: "same queue", firstPort: 9002, retryPort: 9002},
		{name: "interactive retry behind an ordinary assignment", firstPort: 9002, retryPort: 9001},
		{name: "ordinary retry behind an interactive assignment on an ordinary carrier", firstPort: 9001, retryPort: 9002},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(4)
			first, spare := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			if tt.firstPort != tt.retryPort {
				q.interactive = &muxInteractiveQueue{port: 9001}
				reserve := wsMuxWaiter(0, nil)
				q.wait(reserve)
				q.unwait(reserve)
			}
			q.wait(first)
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: tt.firstPort}, timeCreated: 1}, nil) || q.selected != first {
				t.Fatal("the first request did not reserve the ready carrier")
			}

			retry := LocalTCPConn{conn: wsMuxEntryConn{port: tt.retryPort}, timeCreated: 2}
			if q.pushLocal(retry, nil, true) {
				t.Fatal("the stalled open requeued behind a carrier assigned to another user")
			}
			q.wait(spare)
			if !q.pushLocal(retry, nil, true) {
				t.Fatal("the stalled open could not requeue after a spare arrived")
			}
			takeScheduledWSMux(t, q, first, 1)
			takeScheduledWSMux(t, q, spare, 2)
		})
	}
}

func TestWSSMuxSlowOpenAccountsForRequestsWaitingForRanking(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	q.nextRank = make(chan struct{}, 1)
	q.wait(wsMuxWaiter(0, nil))
	q.wait(wsMuxWaiter(0, nil))
	for created := int64(1); created <= 2; created++ {
		if !q.push(LocalTCPConn{timeCreated: created}, nil) {
			t.Fatal("could not queue a request before ranking")
		}
	}
	retry := LocalTCPConn{timeCreated: 3}
	if q.selected != nil || q.pushLocal(retry, nil, true) {
		t.Fatal("the stalled open requeued with only enough carriers for the existing queue")
	}
	q.wait(wsMuxWaiter(0, nil))
	if !q.pushLocal(retry, nil, true) {
		t.Fatal("the stalled open could not requeue after a third carrier became ready")
	}
}

func TestWSSMuxSlowOpenCanRequeueWhileTheReserveTakesAnInteractiveRequest(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	q.interactive = &muxInteractiveQueue{port: 9001}
	reserve, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	q.wait(reserve)
	q.wait(ordinary)
	if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 1}, nil) || q.selected != reserve {
		t.Fatal("the interactive request did not use its reserve")
	}
	if !q.pushLocal(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 2}, nil, true) {
		t.Fatal("the ordinary retry could not use its ready carrier")
	}
	takeScheduledWSMux(t, q, reserve, 1)
	takeScheduledWSMux(t, q, ordinary, 2)
}

func TestWSSMuxSlowOpenDoesNotRequeueOrdinaryTrafficToTheInteractiveReserve(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	q.interactive = &muxInteractiveQueue{port: 9001}
	reserve, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	q.wait(reserve)
	q.wait(ordinary)
	q.unwait(ordinary)

	if q.pushLocal(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}}, nil, true) {
		t.Fatal("the stalled ordinary open was requeued with only the interactive reserve ready")
	}
	if !q.pushLocal(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 1}, nil, true) {
		t.Fatal("the interactive reserve could not take an interactive retry")
	}
	takeScheduledWSMux(t, q, reserve, 1)
	q.wait(reserve)
	q.leave(ordinary)
	if !q.pushLocal(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 2}, nil, true) {
		t.Fatal("the sole carrier could not take an ordinary retry")
	}
	takeScheduledWSMux(t, q, reserve, 2)
}
