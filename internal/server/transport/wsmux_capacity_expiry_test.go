package transport

import (
	"context"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
)

func TestWSSMuxControlSkipsCapacityRequestsForExpiredUsers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1}, silentLogger())
		g := server.newGen(ctx)
		forward := server.forwarder(g)
		go g.localChannel.drain(ctx, server.limits)
		if !forward.offer(LocalTCPConn{timeCreated: nowMillis()}) {
			t.Fatal("original user was not queued")
		}
		time.Sleep(pairingTimeout + time.Millisecond)
		synctest.Wait()
		if g.localChannel.hasPending() {
			t.Fatal("original user had not expired")
		}

		// A failed carrier also asks for a replacement. That independent
		// repair should still go out when the control connection can write.
		g.reqNewConnChan <- struct{}{}
		clientWire, serverWire := net.Pipe()
		defer clientWire.Close()
		defer serverWire.Close()
		received := make(chan struct{}, 10)
		go func() {
			for {
				signal, err := utils.ReceiveBinaryByte(clientWire)
				if err != nil {
					return
				}
				if signal == utils.SG_Chan {
					received <- struct{}{}
				}
			}
		}()
		control := server.control(g, ctx, func() {})
		control.link = controlwire.Net(serverWire)
		done := make(chan struct{})
		go func() { control.run(); close(done) }()
		defer func() { cancel(); <-done }()
		synctest.Wait()
		if got := len(received); got != 1 {
			t.Fatalf("control sent %d requests after the user expired, want only the carrier repair", got)
		}
		<-received

		if !forward.offer(LocalTCPConn{timeCreated: nowMillis()}) {
			t.Fatal("fresh user was not queued")
		}
		synctest.Wait()
		if got := len(received); got != 1 {
			t.Fatalf("fresh user triggered %d requests, want one", got)
		}
		<-received
		for range 2 {
			server.queueCapacityRequest(g, nowMillis())
		}
		synctest.Wait()
		if got := len(received); got != 2 {
			t.Fatalf("control delivered %d queued capacity requests, want two", got)
		}
	})
}

func TestWSSMuxCapacityWithdrawalFreesSpaceAndKeepsOtherUsers(t *testing.T) {
	queue := newWSSMuxCapacityQueue(2)
	deadline := nowMillis() + pairingTimeout.Milliseconds()
	paired, waiting := queue.offerTracked(deadline), queue.offerTracked(deadline)
	if paired == nil || waiting == nil {
		t.Fatal("two users with the same deadline must fit in the queue")
	}
	paired.cancel()
	next := queue.offerTracked(deadline)
	if next == nil {
		t.Fatal("the withdrawn request still occupied a queue slot")
	}
	var retained []*muxCapacityHint
	for range 2 {
		request, ok := queue.takeRequest()
		if !ok {
			t.Fatal("withdrawing one user removed another user's request")
		}
		retained = append(retained, request.hint)
	}
	if !slices.Contains(retained, waiting) || !slices.Contains(retained, next) {
		t.Fatal("withdrawing one user changed the other users' requests")
	}
}

func TestWSSMuxCapacityQueueKeepsFreshDemandWhenFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
		g := server.newGen(ctx)
		forward := server.forwarder(g)
		go g.localChannel.drain(ctx, server.limits)
		if !forward.offer(LocalTCPConn{timeCreated: nowMillis()}) {
			t.Fatal("original user was not queued")
		}
		time.Sleep(pairingTimeout + time.Millisecond)
		synctest.Wait()

		created := nowMillis()
		if !forward.offer(LocalTCPConn{timeCreated: created}) {
			t.Fatal("fresh user was not queued")
		}
		want := created + pairingTimeout.Milliseconds()
		if got, ok := g.capacityRequests.take(); !ok || got != want {
			t.Fatalf("queued capacity deadline = %d, present = %t, want fresh deadline %d", got, ok, want)
		}
	})
}

func TestWSSMuxFullCapacityQueueKeepsTheLaterDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
		g := server.newGen(ctx)
		newer := nowMillis()
		older := newer - (pairingTimeout / 2).Milliseconds()

		// Different forwarding workers can finish queueing out of order.
		server.queueCapacityRequest(g, newer)
		server.queueCapacityRequest(g, older)

		want := newer + pairingTimeout.Milliseconds()
		if got, ok := g.capacityRequests.take(); !ok || got != want {
			t.Fatalf("capacity deadline = %d, present = %t, want later deadline %d", got, ok, want)
		}
	})
}

func TestWSSMuxFullCapacityQueueDiscardsItsEarliestDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1}, silentLogger())
		g := server.newGen(ctx)
		newest := nowMillis()
		earliest := newest - 900
		between := newest - 300

		// Reports can arrive in an order unrelated to expiry.
		server.queueCapacityRequest(g, newest)
		server.queueCapacityRequest(g, earliest)
		server.queueCapacityRequest(g, between)
		var got []int64
		for deadline, ok := g.capacityRequests.take(); ok; deadline, ok = g.capacityRequests.take() {
			got = append(got, deadline)
		}
		want := []int64{between + pairingTimeout.Milliseconds(), newest + pairingTimeout.Milliseconds()}
		if !slices.Equal(got, want) {
			t.Fatalf("queued deadlines = %v, want the two latest deadlines %v", got, want)
		}
	})
}
