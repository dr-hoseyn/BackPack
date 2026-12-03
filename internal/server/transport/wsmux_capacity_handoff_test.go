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
	for _, expired := range []bool{false, true} {
		name := "live demand"
		if expired {
			name = "expired demand"
		}
		t.Run(name, func(t *testing.T) {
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
				if len(g.capacityRequests) != 0 {
					t.Fatal("old control did not take a capacity request into its blocked write")
				}
				if expired {
					time.Sleep(pairingTimeout + time.Millisecond)
				}
				cancelOld()
				oldPeer.Close()
				<-oldDone

				if expired {
					if len(g.capacityRequests) != 0 {
						t.Fatal("failed write restored an expired capacity request")
					}
					return
				}

				select {
				case deadline := <-g.capacityRequests:
					if want := created + pairingTimeout.Milliseconds(); deadline != want {
						t.Fatalf("restored deadline = %d, want original deadline %d", deadline, want)
					}
					g.capacityRequests <- deadline
				default:
					t.Fatal("old control lost the unsent capacity request during replacement")
				}

				replacement, _ := startControl(ctx)
				if got := readSignal(t, replacement, time.Second); got != utils.SG_Chan {
					t.Fatalf("replacement received signal %d, want SG_Chan", got)
				}
			})
		})
	}
}
