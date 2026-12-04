package transport

import (
	"context"
	"net"
	"sync"
	"testing"
	"testing/synctest"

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
