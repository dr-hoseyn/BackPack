package transport

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
	"golang.org/x/time/rate"
)

func TestWSSMuxUDPIdleCloseCancelsBandwidthWait(t *testing.T) {
	for _, direction := range []string{"read", "write"} {
		t.Run(direction, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fw := &udpForwarder{logger: quietLogger(), batchReads: true, flows: make(map[udpFlowKey]*udpFlow)}
				flow := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:5000")})
				fw.flows[flow.key] = flow
				bucket := rate.NewLimiter(0.01, 16)
				bucket.AllowN(time.Now(), bucket.Burst())
				conn := (&limiter{bucket: bucket}).wrap(t.Context(), flow)
				defer conn.Close()
				type result struct {
					n   int
					err error
				}
				done := make(chan result, 1)
				if direction == "read" {
					flow.deliver([]byte("ping"))
					go func() {
						n, err := conn.Read(make([]byte, 16))
						done <- result{n, err}
					}()
				} else {
					go func() {
						n, err := conn.Write([]byte{0, 4, 'p', 'o', 'n', 'g'})
						done <- result{n, err}
					}()
				}
				synctest.Wait()
				if tokens := bucket.Tokens(); tokens >= 0 {
					t.Fatalf("%s is not waiting for bandwidth: %g tokens", direction, tokens)
				}
				time.Sleep(udpIdleTimeout + time.Second)
				flow.closeIfIdle(time.Now())
				synctest.Wait()
				select {
				case got := <-done:
					if got.n != 0 || !errors.Is(got.err, context.Canceled) {
						t.Fatalf("expired flow %s returned %d bytes, %v", direction, got.n, got.err)
					}
				default:
					t.Fatalf("idle cleanup left a %s waiting on the bandwidth limiter", direction)
				}
				if tokens := bucket.Tokens(); tokens < 0 {
					t.Fatalf("canceled %s kept its bandwidth reservation: %g tokens", direction, tokens)
				}
			})
		})
	}
}

func TestUDPReaperKeepsAFlowThatBecameActiveDuringTheSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fw := &udpForwarder{logger: quietLogger(), batchReads: true, flows: make(map[udpFlowKey]*udpFlow)}
		first := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:5000")})
		second := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:5001")})
		time.Sleep(2 * udpIdleTimeout)
		fw.flows[first.key], fw.flows[second.key] = first, second
		first.writeMu.Lock()
		second.writeMu.Lock()
		unlockFirst := sync.OnceFunc(first.writeMu.Unlock)
		unlockSecond := sync.OnceFunc(second.writeMu.Unlock)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			fw.reap(ctx)
		}()
		defer func() {
			cancel()
			unlockFirst()
			unlockSecond()
			<-done
			first.Close()
			second.Close()
		}()

		// Both flows are stale when the sweep starts. Hold whichever one
		// it closes first so the other flow can receive a new datagram.
		var resumed *udpFlow
		select {
		case <-first.done:
			resumed = second
		case <-second.done:
			resumed = first
		}
		const payload = "replies still belong to this flow"
		resumed.deliver([]byte(payload))
		unlockFirst()
		unlockSecond()
		synctest.Wait()
		select {
		case <-resumed.done:
			t.Fatal("idle sweep closed a flow after it received a new datagram")
		default:
		}
		var buf [64]byte
		n, err := network.ReadDatagram(resumed, buf[:])
		if err != nil || string(buf[:n]) != payload {
			t.Fatalf("retained flow yielded %q, %v", buf[:n], err)
		}
	})
}

func TestUDPReaperMeasuresIdleTimeFromTheLastDatagram(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fw := &udpForwarder{logger: quietLogger(), flows: make(map[udpFlowKey]*udpFlow)}
		flow := newUDPFlow(fw, udpFlowKey{peer: netip.MustParseAddrPort("127.0.0.1:5000")})
		fw.flows[flow.key] = flow
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go fw.reap(ctx)
		synctest.Wait()

		time.Sleep(udpIdleTimeout / 2)
		if !flow.deliver([]byte("next datagram")) {
			t.Fatal("live UDP flow refused a datagram")
		}
		if got := time.Duration(flow.lastSeen.Load()); got != udpIdleTimeout/2 {
			t.Errorf("last activity = %v since flow creation, want %v", got, udpIdleTimeout/2)
		}

		time.Sleep(3 * udpIdleTimeout / 4)
		synctest.Wait()
		select {
		case <-flow.done:
			t.Fatal("UDP flow expired before its last datagram became idle")
		default:
		}

		time.Sleep(udpIdleTimeout / 2)
		synctest.Wait()
		select {
		case <-flow.done:
		default:
			t.Fatal("idle UDP flow did not expire")
		}
	})
}
