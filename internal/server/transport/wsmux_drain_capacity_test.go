package transport

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

const drainTestTarget = "127.0.0.1:8081"

func TestWSSMuxDrainRequestsCapacityWithPhysicalHeadroom(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	first := netip.MustParseAddrPort("127.0.0.1:10001")
	second := netip.MustParseAddrPort("127.0.0.1:10002")
	startDrainTestCarrier(t, s, g, first, nil)
	startDrainTestCarrier(t, s, g, second, nil)

	s.applyDrain(g, map[netip.AddrPort]struct{}{first: {}, second: {}})
	created := nowMillis()
	user := offerDrainTestUser(t, s, g, created)
	if got, ok := g.capacityRequests.take(); !ok || got != created+pairingTimeout.Milliseconds() {
		t.Fatalf("capacity deadline = %d, present = %t, want the queued user's deadline", got, ok)
	}
	if !g.localChannel.hasPending() || len(g.admissionSlots) != 2 {
		t.Fatal("drain assigned the new user or released a live carrier's physical slot")
	}

	// Model the dial completing on a backup route within the pairing budget.
	time.Sleep(50 * time.Millisecond)
	_, replacement := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), nil)
	stream := acceptDrainTestUser(t, replacement)
	checkDrainTestRelay(t, user, stream)
}

func TestWSSMuxDrainRechecksExistingDemand(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	first := netip.MustParseAddrPort("127.0.0.1:10001")
	second := netip.MustParseAddrPort("127.0.0.1:10002")

	// Model two live carriers between admissions with no ready waiter.
	for _, address := range []netip.AddrPort{first, second} {
		s.countCarrier(g, address, 1)
		g.admissionSlots <- struct{}{}
	}
	created := nowMillis()
	offerDrainTestUser(t, s, g, created)
	if _, ok := g.capacityRequests.take(); ok {
		t.Fatal("ordinary capacity accounting requested another carrier")
	}
	s.applyDrain(g, map[netip.AddrPort]struct{}{first: {}, second: {}})
	waitDrainCapacity(t, g, created)
}

func TestWSSMuxDrainRechecksSlotReleasedBeforeCarrierStarts(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	first := netip.MustParseAddrPort("127.0.0.1:10001")
	second := netip.MustParseAddrPort("127.0.0.1:10002")
	startDrainTestCarrier(t, s, g, first, nil)
	startDrainTestCarrier(t, s, g, second, nil)
	// Reserve the last slot for a carrier that fails before its worker starts.
	g.admissionSlots <- struct{}{}
	released := make(chan struct{})
	s.applyDrain(g, map[netip.AddrPort]struct{}{first: {}, second: {}})
	created := nowMillis()
	offerDrainTestUser(t, s, g, created)
	if _, ok := g.capacityRequests.take(); ok {
		t.Fatal("capacity request preceded physical slot release")
	}

	g.releaseAdmissionSlot(released)
	<-released
	waitDrainCapacity(t, g, created)
}

func TestWSSMuxDrainCountsFailuresAndRetirementUnderPolicyChanges(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	const closing = 256
	marked := make(map[netip.AddrPort]struct{}, closing)
	for i := range closing {
		address := netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(i+10000))
		marked[address] = struct{}{}
		s.countCarrier(g, address, 1)
	}
	survivor := netip.MustParseAddrPort("127.0.0.1:9000")
	s.countCarrier(g, survivor, 1)
	s.applyDrain(g, marked)

	var done sync.WaitGroup
	for address := range marked {
		done.Go(func() { s.countCarrier(g, address, -1) })
	}
	s.applyDrain(g, nil)
	s.applyDrain(g, marked)
	done.Wait()
	checkDrainCounts(t, s, g, 1, 0)

	retiring := netip.MustParseAddrPort("127.0.0.1:9001")
	s.countCarrier(g, retiring, 1)
	s.applyDrain(g, map[netip.AddrPort]struct{}{retiring: {}})
	checkDrainCounts(t, s, g, 2, 1)
	if !s.retireIdleCarrier(g, pooledMuxSession{
		owner: g.seat.client(), localIdle: true, idleFloor: 1, drainPeer: retiring,
	}) {
		t.Fatal("could not retire the idle carrier")
	}
	checkDrainCounts(t, s, g, 1, 0)
}

func checkDrainCounts(t *testing.T, s *WsMuxTransport, g *wsMuxGen, live, draining int32) {
	t.Helper()
	s.counterMutex.Lock()
	defer s.counterMutex.Unlock()
	if sessions := atomic.LoadInt32(&s.sessionCounter); sessions != live || g.drain.draining != draining {
		t.Fatalf("session count = %d, draining = %d, want %d and %d", sessions, g.drain.draining, live, draining)
	}
}

func waitDrainCapacity(t *testing.T, g *wsMuxGen, created int64) {
	t.Helper()
	timeout := time.After(time.Second)
	for {
		select {
		case <-g.capacityRequests.wakeups():
			if got, ok := g.capacityRequests.take(); ok {
				if want := created + pairingTimeout.Milliseconds(); got != want {
					t.Fatalf("capacity deadline = %d, want %d", got, want)
				}
				return
			}
		case <-timeout:
			t.Fatal("no capacity request for the queued user")
		}
	}
}

func TestWSSMuxDrainAndCarrierLossPreserveQueuedDemand(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	first := netip.MustParseAddrPort("127.0.0.1:10001")
	second := netip.MustParseAddrPort("127.0.0.1:10002")
	_, firstPeer := startDrainTestCarrier(t, s, g, first, nil)
	existing := offerDrainTestUser(t, s, g, nowMillis())
	existingStream := acceptDrainTestUser(t, firstPeer)
	checkDrainTestRelay(t, existing, existingStream)
	if _, ok := g.capacityRequests.take(); !ok {
		t.Fatal("the first user did not request ordinary pool capacity")
	}

	startDrainTestCarrier(t, s, g, second, nil)
	releaseContext, release := context.WithCancel(t.Context())
	defer release()
	failed, _ := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10003"), releaseContext.Done())
	s.applyDrain(g, map[netip.AddrPort]struct{}{first: {}, second: {}})
	go failed.Close()
	select {
	case <-failed.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("carrier did not begin closing")
	}

	user := offerDrainTestUser(t, s, g, nowMillis())
	if s.forwarder(g).offer(LocalTCPConn{timeCreated: nowMillis()}) {
		t.Fatal("the full user queue admitted a second user")
	}
	if _, ok := g.capacityRequests.take(); ok {
		t.Fatal("drain asked for more physical capacity while all slots were still reserved")
	}
	repairs := g.carrierRepairs
	select {
	case <-repairs:
		t.Fatal("repair ran before the failed carrier released its slot")
	default:
	}

	release()
	select {
	case <-repairs:
	case <-time.After(time.Second):
		t.Fatal("repair missed the waiting user after slot release")
	}
	time.Sleep(50 * time.Millisecond)
	_, replacement := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10004"), nil)
	stream := acceptDrainTestUser(t, replacement)
	checkDrainTestRelay(t, user, stream)
	checkDrainTestRelay(t, existing, existingStream)
	checkDrainCounts(t, s, g, 3, 2)
	if streams := atomic.LoadInt32(&s.streamCounter); streams != 2 {
		t.Fatalf("stream count = %d, want the two relayed users", streams)
	}
	user.Close()
	existing.Close()
	eventually(t, time.Second, func() bool {
		return atomic.LoadInt32(&s.streamCounter) == 0
	}, "relayed users did not release their stream counts")
}

func newDrainTestGeneration(t *testing.T) (*WsMuxTransport, *wsMuxGen) {
	t.Helper()
	t.Setenv("BP_WSSMUX_DRAIN_PEERS", "")
	t.Setenv("BP_WSSMUX_INTERACTIVE_PORT", "")
	t.Setenv("BP_WSSMUX_TRACE_PORT", "")
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 8, MaxSessions: 3}, silentLogger())
	g := s.newGen(s.run.context())
	g.drain = &wsMuxDrain{
		liveByPeer: make(map[netip.AddrPort]int32),
		wakeup:     make(chan struct{}, 1),
	}
	go s.reconcileDrainCapacity(g)
	if !g.seat.sit(g.ctx, func() {}, func() {
		g.carrierRepairs = make(chan struct{}, 1)
	}, func(context.Context, func()) {}) {
		t.Fatal("could not install the control owner")
	}
	return s, g
}

func startDrainTestCarrier(t *testing.T, s *WsMuxTransport, g *wsMuxGen, address netip.AddrPort, allowRelease <-chan struct{}) (*smux.Session, *smux.Session) {
	t.Helper()
	select {
	case g.admissionSlots <- struct{}{}:
	default:
		t.Fatal("no free physical admission slot")
	}
	released := make(chan struct{})
	local, remote := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	carrier, err := network.NewWatchedWSMuxSession(local, nil, cfg, smux.Client, func() {
		if allowRelease != nil {
			select {
			case <-allowRelease:
			case <-g.ctx.Done():
			}
		}
		g.releaseAdmissionSlot(released)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { carrier.Close() })
	peer, err := smux.Server(remote, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	s.startCarrier(g, pooledMuxSession{
		Session: carrier, owner: g.seat.client(), admissionReleased: released,
		draining: func() bool { return g.drain.marked(address) }, drainPeer: address,
	})
	return carrier, peer
}

func offerDrainTestUser(t *testing.T, s *WsMuxTransport, g *wsMuxGen, created int64) net.Conn {
	t.Helper()
	local, user := net.Pipe()
	t.Cleanup(func() { user.Close(); local.Close() })
	if !s.limits.acquire() || !s.forwarder(g).offer(LocalTCPConn{
		conn: local, remoteAddr: drainTestTarget, timeCreated: created,
	}) {
		t.Fatal("could not admit the test user")
	}
	return user
}

func acceptDrainTestUser(t *testing.T, peer *smux.Session) *smux.Stream {
	t.Helper()
	peer.SetDeadline(time.Now().Add(pairingTimeout))
	stream, err := peer.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stream.Close() })
	stream.SetDeadline(time.Now().Add(pairingTimeout))
	if target, err := utils.ReceiveBinaryString(stream); err != nil || target != drainTestTarget {
		t.Fatalf("received target %q, err = %v", target, err)
	}
	return stream
}

func checkDrainTestRelay(t *testing.T, user net.Conn, stream *smux.Stream) {
	t.Helper()
	const payload = "backpack"
	user.SetDeadline(time.Now().Add(time.Second))
	stream.SetDeadline(time.Now().Add(time.Second))
	if _, err := stream.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(user, got); err != nil || string(got) != payload {
		t.Fatalf("relay got %q, err = %v", got, err)
	}
}

func TestWSSMuxDrainKeepsUsableCarriersAtTheIdleFloor(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	marked := netip.MustParseAddrPort("127.0.0.1:10001")
	kept := netip.MustParseAddrPort("127.0.0.1:10002")
	spare := netip.MustParseAddrPort("127.0.0.1:10003")
	for _, peer := range []netip.AddrPort{marked, kept, spare} {
		s.countCarrier(g, peer, 1)
	}
	s.applyDrain(g, map[netip.AddrPort]struct{}{marked: {}})

	retire := func(peer netip.AddrPort, localIdle bool) bool {
		return s.retireIdleCarrier(g, pooledMuxSession{
			owner: g.seat.client(), localIdle: localIdle, idleFloor: 1, drainPeer: peer,
		})
	}
	if !retire(spare, true) {
		t.Fatal("surplus usable carrier could not retire")
	}
	if retire(kept, true) {
		t.Fatal("idle retirement removed the last carrier that can admit users")
	}
	checkDrainCounts(t, s, g, 2, 1)
	if !retire(marked, false) {
		t.Fatal("idle draining carrier was held by the whole-tunnel quiet period")
	}
	checkDrainCounts(t, s, g, 1, 0)
}

func TestWSSMuxDrainKeepsIdleCarrierWhenQueuedDemandExpired(t *testing.T) {
	s, g := newDrainTestGeneration(t)
	g.admissionSlots = make(chan struct{}, 1)
	g.admissionSlots <- struct{}{}
	drained := netip.MustParseAddrPort("127.0.0.1:10001")
	s.countCarrier(g, drained, 1)
	s.applyDrain(g, map[netip.AddrPort]struct{}{drained: {}})

	// Model an expired entry whose pairing timer has not run yet.
	if !g.localChannel.push(LocalTCPConn{timeCreated: nowMillis() - pairingTimeout.Milliseconds()}, nil) {
		t.Fatal("could not queue expired demand")
	}
	if s.retireDrainingCarrier(g, pooledMuxSession{
		owner: g.seat.client(), drainPeer: drained, admissionReleased: make(chan struct{}),
	}) {
		t.Fatal("expired demand caused early retirement")
	}
	checkDrainCounts(t, s, g, 1, 1)
}

func TestWSSMuxDrainReplacesIdleCarrierAtFullPoolFloor(t *testing.T) {
	for _, tt := range []struct {
		name   string
		active bool
	}{
		{name: "already idle when demand arrives"},
		{name: "last relay finishes while a user waits", active: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g := newDrainTestGeneration(t)
			g.admissionSlots = make(chan struct{}, 1)
			g.admissionSlots <- struct{}{}
			drained := netip.MustParseAddrPort("127.0.0.1:10001")
			released := make(chan struct{})
			releaseAllowed := make(chan struct{})
			allowRelease := sync.OnceFunc(func() { close(releaseAllowed) })
			local, remote := net.Pipe()
			defer remote.Close()
			cfg := smux.DefaultConfig()
			cfg.KeepAliveDisabled = true
			carrier, err := network.NewWatchedWSMuxSession(local, nil, cfg, smux.Client, func() {
				<-releaseAllowed
				g.releaseAdmissionSlot(released)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer carrier.Close()
			defer allowRelease()
			peer, err := smux.Server(remote, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			s.startCarrier(g, pooledMuxSession{
				Session: carrier, owner: g.seat.client(), localIdle: true, idleFloor: 1,
				drainPeer: drained, draining: func() bool { return g.drain.marked(drained) },
				admissionReleased: released,
			})
			eventually(t, time.Second, func() bool {
				g.localChannel.mu.Lock()
				defer g.localChannel.mu.Unlock()
				return len(g.localChannel.readyWaiters) == 1
			}, "the original carrier did not become ready")

			var active net.Conn
			var activeStream *smux.Stream
			if tt.active {
				active = offerDrainTestUser(t, s, g, nowMillis())
				activeStream = acceptDrainTestUser(t, peer)
				_, _ = g.capacityRequests.take()
			}
			s.applyDrain(g, map[netip.AddrPort]struct{}{drained: {}})
			created := nowMillis()
			user := offerDrainTestUser(t, s, g, created)
			if tt.active {
				checkDrainTestRelay(t, active, activeStream)
				active.Close()
				activeStream.Close()
			}
			select {
			case <-carrier.CloseChan():
			case <-time.After(time.Second):
				t.Fatal("idle draining carrier kept the last slot while the user was queued")
			}
			if _, ok := g.capacityRequests.take(); ok {
				t.Fatal("server requested a replacement before the draining carrier released its slot")
			}
			allowRelease()
			waitDrainCapacity(t, g, created)
			if len(g.admissionSlots) != 0 || !g.localChannel.hasPending() {
				t.Fatal("replacement request did not preserve the queued user after closing the carrier")
			}
			_, replacement := startDrainTestCarrier(t, s, g, netip.MustParseAddrPort("127.0.0.1:10002"), nil)
			checkDrainTestRelay(t, user, acceptDrainTestUser(t, replacement))
		})
	}
}

func TestWSSMuxDrainRetirementUsesOnlyTheOriginalPairingDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, g := newDrainTestGeneration(t)
		g.admissionSlots = make(chan struct{}, 1)
		g.admissionSlots <- struct{}{}
		address := netip.MustParseAddrPort("127.0.0.1:10001")
		local, peer := net.Pipe()
		defer peer.Close()
		released := make(chan struct{})
		cfg := smux.DefaultConfig()
		cfg.KeepAliveDisabled = true
		carrier, err := network.NewWatchedWSMuxSession(local, nil, cfg, smux.Client, func() {
			g.releaseAdmissionSlot(released)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer carrier.Close()
		s.startCarrier(g, pooledMuxSession{
			Session: carrier, owner: g.seat.client(), idleFloor: 1,
			drainPeer: address, draining: func() bool { return g.drain.marked(address) },
			admissionReleased: released,
		})
		s.applyDrain(g, map[netip.AddrPort]struct{}{address: {}})
		created := nowMillis()
		offerDrainTestUser(t, s, g, created)
		waitDrainCapacity(t, g, created)
		synctest.Wait()
		if len(g.carrierRepairs) != 0 {
			t.Fatal("drain retirement also queued a repair with a fresh deadline")
		}
	})
}
