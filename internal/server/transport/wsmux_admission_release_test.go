package transport

import (
	"context"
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
	"github.com/xtaci/smux"
)

type heldCarrierClose struct {
	net.Conn
	closing chan struct{}
	proceed <-chan struct{}
}

func (c *heldCarrierClose) Close() error {
	close(c.closing)
	<-c.proceed
	return c.Conn.Close()
}

func TestWSSMuxServerReadinessExcludesClosingCarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1, MaxSessions: 1}, silentLogger())
		s.status.set("Connected (wssmux)")
		g := s.newGen(s.run.context())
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
		defer session.CloseAsync()
		s.startCarrier(g, pooledMuxSession{Session: session, owner: g.ctx, admissionReleased: released})
		synctest.Wait()
		if !s.DataReady() {
			t.Fatal("admitted carrier did not make the server ready")
		}

		session.CloseAsync()
		<-wire.closing
		synctest.Wait()
		if s.DataReady() {
			t.Fatal("server reported a closing carrier as usable")
		}
		if got := len(g.admissionSlots); got != 1 {
			t.Fatalf("held carrier uses %d physical admission slots, want one", got)
		}

		finishClose()
		<-released
		synctest.Wait()
		if got := len(g.admissionSlots); got != 0 {
			t.Fatalf("closed carrier uses %d physical admission slots, want zero", got)
		}
	})
}

func TestWSSMuxIdleCarrierReleaseRechecksQueuedDemand(t *testing.T) {
	for _, pending := range []bool{false, true} {
		name := "quiet"
		if pending {
			name = "user arrives during close"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1, MaxSessions: 2}, silentLogger())
				g := s.newGen(ctx)
				repairs := newWSSMuxCarrierRepairs()
				if !g.seat.sit(ctx, func() {}, func() { g.carrierRepairs = repairs }, func(context.Context, func()) {}) {
					t.Fatal("could not install the control owner")
				}
				owner := g.seat.client()
				s.countGeneration(ctx, &s.sessionCounter, 2)
				g.admissionSlots <- struct{}{}
				g.admissionSlots <- struct{}{}

				local, peer := net.Pipe()
				defer peer.Close()
				proceed := make(chan struct{})
				finishClose := sync.OnceFunc(func() { close(proceed) })
				defer finishClose()
				wire := &heldCarrierClose{Conn: local, closing: make(chan struct{}), proceed: proceed}
				released := make(chan struct{})
				cfg := smux.DefaultConfig()
				cfg.KeepAliveDisabled = true
				carrier, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
					<-g.admissionSlots
					close(released)
				})
				if err != nil {
					t.Fatal(err)
				}
				entry := pooledMuxSession{Session: carrier, owner: owner, localIdle: true, idleFloor: 1}
				loop := s.session(g, owner)
				loop.admissionReleased = released
				loop.repairPendingOnLoss = true
				loop.idleTimeout = time.Second
				loop.idleRetire = func() bool { return s.retireIdleCarrier(g, entry) }

				done := make(chan struct{})
				go func() { defer close(done); loop.run(carrier) }()
				select {
				case <-wire.closing:
				case <-time.After(2 * time.Second):
					t.Fatal("idle carrier did not start closing")
				}
				if got := len(g.admissionSlots); got != 2 {
					t.Fatalf("admission slots while closing = %d, want 2", got)
				}
				if pending && !g.localChannel.push(LocalTCPConn{timeCreated: nowMillis()}, nil) {
					t.Fatal("could not queue demand while the carrier closed")
				}
				if len(repairs.wakeups()) != 0 {
					t.Fatal("carrier repair was requested before the physical slot was free")
				}
				finishClose()
				<-done
				if got := len(repairs.wakeups()) != 0; got != pending {
					t.Fatalf("repair requested = %v, want %v", got, pending)
				}
				if got := atomic.LoadInt32(&s.sessionCounter); got != 1 || len(g.admissionSlots) != 1 {
					t.Fatalf("retirement left %d counted carriers and %d reserved slots, want one of each", got, len(g.admissionSlots))
				}
			})
		})
	}
}

func TestWSSMuxControlWaitsForPhysicalAdmissionHeadroom(t *testing.T) {
	for _, tt := range []struct {
		name        string
		initial     bool
		repairs     int
		allowExpiry bool
	}{
		{name: "queued capacity"},
		{name: "initial replay", initial: true},
		{name: "carrier repair", repairs: 1},
		{name: "carrier repairs exceed the user capacity queue", repairs: 3},
		{name: "request expires before a slot opens", allowExpiry: true},
		{name: "repair expires before a slot opens", repairs: 1, allowExpiry: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1, MaxSessions: 1}, silentLogger())
				g := s.newGen(ctx)
				g.admissionSlots <- struct{}{}
				server, peer := net.Pipe()
				defer peer.Close()
				loop := s.control(g, ctx, func() {})
				loop.link = controlwire.Net(server)
				deadline := nowMillis() + pairingTimeout.Milliseconds()
				switch {
				case tt.initial:
					loop.initialCapacityDeadline = deadline
				case tt.repairs > 0:
					repairs := newWSSMuxCarrierRepairs()
					for range tt.repairs {
						repairs.offer(deadline)
					}
					loop.carrierRepairs = repairs
				default:
					g.capacityRequests.offer(deadline)
				}
				signals := make(chan struct{}, 4)
				go func() {
					for {
						signal, err := utils.ReceiveBinaryByte(peer)
						if err != nil {
							return
						}
						if signal == utils.SG_Chan {
							signals <- struct{}{}
						}
					}
				}()
				done := make(chan struct{})
				go func() { defer close(done); loop.run() }()
				defer func() { cancel(); <-done }()
				synctest.Wait()
				if len(signals) != 0 {
					t.Fatal("control requested a new carrier while every physical slot was reserved")
				}
				if tt.allowExpiry {
					time.Sleep(pairingTimeout + time.Millisecond)
				}
				g.releaseAdmissionSlot(nil)
				synctest.Wait()
				want := max(1, tt.repairs)
				if tt.allowExpiry {
					want = 0
				}
				if got := len(signals); got != want {
					t.Fatalf("capacity signals after releasing a physical slot = %d, want %d", got, want)
				}
			})
		})
	}
}

func TestWSSMuxKeepsAdmissionSlotUntilTheCarrierCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner, cancel := context.WithCancel(t.Context())
		defer cancel()
		local, peer := net.Pipe()
		defer peer.Close()
		proceed := make(chan struct{})
		finishClose := sync.OnceFunc(func() { close(proceed) })
		defer finishClose()
		wire := &heldCarrierClose{Conn: local, closing: make(chan struct{}), proceed: proceed}

		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		cfg := smux.DefaultConfig()
		cfg.KeepAliveDisabled = true
		session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() { <-slots })
		if err != nil {
			t.Fatal(err)
		}
		queue := make(chan pooledMuxSession, 1)
		if !enqueueMuxSession(queue, owner, session) {
			t.Fatal("data session was rejected")
		}
		cancel()
		<-wire.closing
		synctest.Wait()
		if got := len(slots); got != 1 {
			t.Fatalf("admission slots reserved during carrier close = %d, want 1", got)
		}

		finishClose()
		synctest.Wait()
		if got := len(slots); got != 0 {
			t.Fatalf("admission slots reserved after carrier close = %d, want 0", got)
		}
	})
}
