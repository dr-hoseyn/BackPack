package transport

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
)

func TestWSSMuxReplacementControlRetriesUnsentCapacity(t *testing.T) {
	for _, tt := range []struct {
		name      string
		expired   bool
		competing time.Duration
	}{
		{name: "live demand"},
		{name: "expired demand", expired: true},
		{name: "older deadline queued during the write", competing: -time.Second},
		{name: "later deadline queued during the write", competing: time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
				g := s.newGen(ctx)
				go g.localChannel.drain(ctx, s.limits)

				created := nowMillis()
				if !s.forwarder(g).offer(LocalTCPConn{timeCreated: created}) {
					t.Fatal("user was not admitted to the pairing queue")
				}
				startControl := func(owner context.Context) (net.Conn, <-chan struct{}) {
					peer, wire := net.Pipe()
					t.Cleanup(func() { peer.Close() })
					loop := s.control(g, owner, func() {})
					loop.link = controlwire.Net(wire)
					done := make(chan struct{})
					go func() { loop.run(); close(done) }()
					return peer, done
				}

				oldOwner, cancelOld := context.WithCancel(ctx)
				defer cancelOld()
				oldPeer, oldDone := startControl(oldOwner)
				synctest.Wait()
				if _, exists := g.capacityRequests.take(); exists {
					t.Fatal("old control did not take a capacity request into its blocked write")
				}
				want := created + pairingTimeout.Milliseconds()
				if tt.competing != 0 {
					if tt.competing > 0 {
						time.Sleep(tt.competing)
					}
					other := created + tt.competing.Milliseconds()
					s.queueCapacityRequest(g, other)
					want = max(want, other+pairingTimeout.Milliseconds())
				}
				if tt.expired {
					time.Sleep(pairingTimeout + time.Millisecond)
				}
				cancelOld()
				oldPeer.Close()
				<-oldDone

				if tt.expired {
					if _, exists := g.capacityRequests.take(); exists {
						t.Fatal("failed write restored an expired capacity request")
					}
					return
				}

				deadline, exists := g.capacityRequests.take()
				if !exists {
					t.Fatal("old control lost the unsent capacity request during replacement")
				}
				if deadline != want {
					t.Fatalf("restored deadline = %d, want latest live deadline %d", deadline, want)
				}
				g.capacityRequests.offer(deadline)

				replacement, _ := startControl(ctx)
				if got := readSignal(t, replacement, time.Second); got != utils.SG_Chan {
					t.Fatalf("replacement received signal %d, want SG_Chan", got)
				}
			})
		})
	}
}

func TestWSSMuxBlockedCapacityWriteEndsAtTheUsersDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1}, silentLogger())
		g := s.newGen(ctx)
		startControl := func() (net.Conn, <-chan struct{}) {
			peer, wire := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			loop := s.control(g, ctx, func() {})
			loop.link = controlwire.Net(wire)
			done := make(chan struct{})
			go func() { loop.run(); close(done) }()
			return peer, done
		}

		s.queueCapacityRequest(g, nowMillis())
		_, blocked := startControl()
		synctest.Wait()
		time.Sleep(pairingTimeout - time.Second)
		s.queueCapacityRequest(g, nowMillis())
		synctest.Wait()
		select {
		case <-blocked:
			t.Fatal("blocked write ended before the first user's deadline")
		default:
		}
		time.Sleep(time.Second + time.Millisecond)
		synctest.Wait()
		select {
		case <-blocked:
		default:
			t.Fatal("expired capacity request still held the control writer")
		}

		replacement, _ := startControl()
		if got := readSignal(t, replacement, time.Second); got != utils.SG_Chan {
			t.Fatalf("replacement received signal %d, want the fresh request", got)
		}
		synctest.Wait()
		if _, exists := g.capacityRequests.take(); exists {
			t.Fatal("expired capacity request returned to the queue")
		}
	})
}

func TestWSSMuxReplacementPreservesAnInterruptedInitialCapacityReplay(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cancelFirst bool
		expired     bool
	}{
		{name: "lost while sending"},
		{name: "lost before sending", cancelFirst: true},
		{name: "user already expired", cancelFirst: true, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
				g := s.newGen(ctx)
				created := nowMillis()
				if !s.forwarder(g).offer(LocalTCPConn{timeCreated: created}) {
					t.Fatal("user was not admitted")
				}
				// The previous peer received this request without opening a
				// data carrier. The next seat takes responsibility for it.
				initial, ok := g.capacityRequests.take()
				if !ok || initial != created+pairingTimeout.Milliseconds() {
					t.Fatal("missing initial capacity request")
				}
				if tc.expired {
					time.Sleep(pairingTimeout + time.Millisecond)
				}
				owner, cancelOwner := context.WithCancel(ctx)
				defer cancelOwner()
				peer, wire := net.Pipe()
				defer peer.Close()
				loop := s.control(g, owner, func() {})
				loop.link = controlwire.Net(wire)
				loop.initialCapacityDeadline = initial
				if tc.cancelFirst {
					cancelOwner()
					peer.Close()
				}
				done := make(chan struct{})
				go func() { defer close(done); loop.run() }()
				synctest.Wait()
				if !tc.cancelFirst {
					cancelOwner()
					peer.Close()
				}
				<-done

				got, pending := g.capacityRequests.take()
				if tc.expired {
					if pending {
						t.Fatal("expired demand was restored to the queue")
					}
					return
				}
				if !pending || got != initial {
					t.Fatalf("restored deadline = %d, present = %t, want %d", got, pending, initial)
				}
				g.capacityRequests.offer(got)
				replacementPeer, replacementWire := net.Pipe()
				defer replacementPeer.Close()
				replacement := s.control(g, ctx, func() {})
				replacement.link = controlwire.Net(replacementWire)
				go replacement.run()
				if signal := readSignal(t, replacementPeer, time.Second); signal != utils.SG_Chan {
					t.Fatalf("replacement received signal %d, want SG_Chan", signal)
				}
			})
		})
	}
}
