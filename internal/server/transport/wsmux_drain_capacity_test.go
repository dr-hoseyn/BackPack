package transport

import (
	"context"
	"io"
	"net"
	"net/netip"
	"testing"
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

	// Track two live carriers between admissions, when neither has a ready
	// waiter to take the queued user.
	for _, address := range []netip.AddrPort{first, second} {
		local, peer := net.Pipe()
		t.Cleanup(func() { peer.Close(); local.Close() })
		carrier, err := smux.Client(local, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { carrier.Close() })
		t.Cleanup(g.drain.track(pooledMuxSession{
			Session: carrier, owner: g.seat.client(), draining: g.drain.forPeer(address.String()),
		}))
		s.countGeneration(g.ctx, &s.sessionCounter, 1)
		g.admissionSlots <- struct{}{}
	}
	created := nowMillis()
	offerDrainTestUser(t, s, g, created)
	if _, ok := g.capacityRequests.take(); ok {
		t.Fatal("ordinary capacity accounting requested another carrier")
	}
	s.applyDrain(g, map[netip.AddrPort]struct{}{first: {}, second: {}})
	if got, ok := g.capacityRequests.take(); !ok || got != created+pairingTimeout.Milliseconds() {
		t.Fatalf("drain update capacity deadline = %d, present = %t, want the original deadline", got, ok)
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
	g.drain = &wsMuxDrain{}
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
		<-g.admissionSlots
		close(released)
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
		draining: g.drain.forPeer(address.String()),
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
