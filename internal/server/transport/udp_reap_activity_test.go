package transport

import (
	"context"
	"net/netip"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
)

func TestUDPReaperKeepsAFlowThatBecameActiveDuringTheSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fw := &udpForwarder{logger: quietLogger(), batchReads: true, flows: make(map[netip.AddrPort]*udpFlow)}
		first := newUDPFlow(fw, netip.MustParseAddrPort("127.0.0.1:5000"))
		second := newUDPFlow(fw, netip.MustParseAddrPort("127.0.0.1:5001"))
		stale := time.Now().Add(-2 * udpIdleTimeout).UnixNano()
		first.lastSeen.Store(stale)
		second.lastSeen.Store(stale)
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
