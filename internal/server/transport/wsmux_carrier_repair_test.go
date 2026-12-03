package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
)

func TestWSSMuxReplacementControlOnlyReceivesCurrentCarrierRepairs(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	g := s.newGen(s.run.context())
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})

	seat := func(previous context.Context) (*websocket.Conn, context.Context) {
		t.Helper()
		var conn *websocket.Conn
		for {
			connected, err := network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", "/channel",
				time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
			if err == nil {
				conn = connected
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("control handshake failed: %v", err)
			case <-time.After(10 * time.Millisecond):
			}
		}
		t.Cleanup(func() { conn.Close() })
		for {
			if owner := g.seat.client(); owner != previous && owner.Err() == nil {
				return conn, owner
			}
			select {
			case <-ctx.Done():
				t.Fatal("authenticated control channel never acquired the seat")
			case <-time.After(time.Millisecond):
			}
		}
	}

	_, oldOwner := seat(nil)
	oldCarrier := s.session(g, oldOwner)
	s.countGeneration(g.ctx, &s.sessionCounter, 1)
	replacement, newOwner := seat(oldOwner)
	if oldOwner.Err() == nil {
		t.Fatal("replacement did not cancel the old control peer")
	}

	oldCarrier.failed(nil, io.ErrClosedPipe)
	s.countGeneration(g.ctx, &s.sessionCounter, 1)
	s.session(g, newOwner).failed(nil, io.ErrClosedPipe)

	link := controlwire.WS(replacement)
	readRequests := func(want int, deadline time.Time) int {
		t.Helper()
		if err := link.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		count := 0
		for count < want {
			signal, err := link.Receive()
			if err != nil {
				var timeout net.Error
				if errors.As(err, &timeout) && timeout.Timeout() {
					return count
				}
				t.Fatalf("control peer failed while reading requests: %v", err)
			}
			if signal == utils.SG_Chan {
				count++
			}
		}
		return count
	}
	if readRequests(1, time.Now().Add(2*time.Second)) != 1 {
		t.Fatal("current carrier failure did not request a replacement")
	}
	if readRequests(1, time.Now().Add(150*time.Millisecond)) != 0 {
		t.Fatal("old carrier failure requested a connection from its replacement peer")
	}
}
