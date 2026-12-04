package transport

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxCapacityRequestExpiresWhileWaitingInControlInbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const addr = "data-endpoint"
		client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
			Endpoints: network.NewEndpoints(addr), ConnPoolSize: 1, MaxSessions: 2,
			DialTimeOut: time.Second}, silentLogger())
		defer func() { client.state.Stop(); client.state.Wait() }()
		client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {
			retryAt: time.Now().Add(3 * controlwire.ForwardPairingTimeout),
		}}
		loop := client.control()
		link := &wssMuxBlockedHeartbeatLink{
			ctx: loop.ctx, incoming: make(chan byte), resume: make(chan struct{}),
		}
		loop.link = link
		go loop.run()

		link.incoming <- utils.SG_HB
		link.incoming <- utils.SG_Chan
		synctest.Wait()

		// The reader has accepted the request. The loop is still writing
		// the heartbeat reply and cannot dispatch it.
		time.Sleep(controlwire.ForwardPairingTimeout)
		close(link.resume)
		synctest.Wait()
		if got := atomic.LoadInt32(&client.loadConnections); got != 0 {
			t.Fatalf("the expired request was recorded as fresh demand: %d", got)
		}

		link.incoming <- utils.SG_Chan
		synctest.Wait()
		if got := atomic.LoadInt32(&client.loadConnections); got != 1 {
			t.Fatalf("fresh capacity requests recorded: %d, want 1", got)
		}
	})
}

type wssMuxBlockedHeartbeatLink struct {
	ctx      context.Context
	incoming chan byte
	resume   chan struct{}
}

func (l *wssMuxBlockedHeartbeatLink) SetReadDeadline(time.Time) error { return nil }
func (l *wssMuxBlockedHeartbeatLink) Close()                          {}

func (l *wssMuxBlockedHeartbeatLink) Send(signal byte) error {
	if signal == utils.SG_HB {
		select {
		case <-l.resume:
		case <-l.ctx.Done():
			return l.ctx.Err()
		}
	}
	return nil
}

func (l *wssMuxBlockedHeartbeatLink) Receive() (byte, error) {
	select {
	case signal := <-l.incoming:
		return signal, nil
	case <-l.ctx.Done():
		return 0, l.ctx.Err()
	}
}
