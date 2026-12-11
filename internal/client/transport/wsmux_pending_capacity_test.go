package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

func TestWSSMuxCapacityRequestWaitsForAPendingDialSlot(t *testing.T) {
	const token = "pending-capacity-test-token"
	incoming := make(chan struct{}, 40)
	allowUpgrade := make(chan struct{}, 2)
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		incoming <- struct{}{}
		select {
		case <-allowUpgrade:
		case <-r.Context().Done():
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			http.Error(w, "proof unavailable", http.StatusInternalServerError)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		conn, err := upgrader.Upgrade(w, r, headers)
		if err == nil {
			defer conn.Close()
			_, _ = io.Copy(io.Discard, network.WSMuxStream(conn))
		}
	}))
	defer peer.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	cfg := smux.DefaultConfig()
	client := NewWSMuxClient(ctx, &WsMuxConfig{
		Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
		Mode: config.WSSMUX, DialTimeOut: 4 * time.Second, ConnPoolSize: 1, MaxSessions: 32,
		MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
	}, silentLogger())
	defer func() { cancel(); client.WaitStopped() }()
	for range client.maxPendingDials() {
		client.state.Go(client.tunnelDialer)
	}
	for i := range client.maxPendingDials() {
		select {
		case <-incoming:
		case <-ctx.Done():
			t.Fatalf("only %d data upgrades reached the fixture", i)
		}
	}

	asked := client.control().asked
	for range 8 {
		asked(time.Now())
	}
	select {
	case <-incoming:
		t.Fatal("request started a dial while the pending limit was full")
	case <-time.After(100 * time.Millisecond):
	}

	allowUpgrade <- struct{}{}
	select {
	case <-incoming:
	case <-time.After(time.Second):
		t.Fatal("capacity request was lost when the pending slot became free")
	}
	allowUpgrade <- struct{}{}
	select {
	case <-incoming:
		t.Fatal("requests blocked on the same pending limit were not coalesced")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestWSSMuxBlockedCapacityOffersDoNotAllocateWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const addr = "127.0.0.1:443"
		ctx, cancel := context.WithCancel(t.Context())
		client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
			Endpoints: network.NewEndpoints(addr), ConnPoolSize: 1, MaxSessions: 4}, silentLogger())
		defer func() { cancel(); client.state.Wait() }()
		client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {retryAt: time.Now().Add(time.Minute)}}

		ask := client.control().asked
		ask(time.Now())
		synctest.Wait()
		if allocs := testing.AllocsPerRun(256, func() { ask(time.Now()) }); allocs != 0 {
			t.Fatalf("coalesced capacity offers allocated %.1f objects per request", allocs)
		}
		if got := atomic.LoadInt32(&client.loadConnections); got != 258 {
			t.Fatalf("recorded %d requests, want 258", got)
		}
	})
}

func TestWSSMuxPendingCapacityWaitStopsAtItsDeadlineOrCancellation(t *testing.T) {
	for _, tt := range []struct {
		name      string
		cancelNow bool
		liveFull  bool
	}{
		{name: "pending limit deadline"},
		{name: "live limit deadline", liveFull: true},
		{name: "control canceled", cancelNow: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: 1}, silentLogger())
				if tt.liveFull {
					client.poolConnections = int32(client.poolLimit())
				} else {
					client.dialingConnections = int32(client.maxPendingDials())
				}
				deadline := time.Now().Add(time.Second)
				done := make(chan func(), 1)
				go func() { done <- client.waitForTunnelDial(ctx, deadline, []string{"127.0.0.1:443"}) }()
				synctest.Wait()
				select {
				case <-done:
					t.Fatal("gave up before a slot could become available")
				default:
				}
				if tt.cancelNow {
					cancel()
				} else {
					time.Sleep(time.Second)
				}
				if finish := <-done; finish != nil {
					finish()
					t.Fatal("expired capacity request reserved a dial")
				}
			})
		})
	}
}

func TestWSSMuxCapacitySurvivesCooldownWithAllPendingSlotsOccupied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const addr = "127.0.0.1:443"
		ctx := t.Context()
		client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: 1, MaxSessions: 32}, silentLogger())
		client.dialingConnections = int32(client.maxPendingDials())
		client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {retryAt: time.Now().Add(time.Second)}}

		done := make(chan func(), 1)
		deadline := time.Now().Add(2 * time.Second)
		go func() { done <- client.waitForTunnelDial(ctx, deadline, []string{addr}) }()
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case finish := <-done:
			if finish != nil {
				finish()
			}
			t.Fatal("request did not wait for a pending slot after the route cooled down")
		default:
		}

		atomic.AddInt32(&client.dialingConnections, -1)
		client.notifyPoolSlotRelease()
		finish := <-done
		if finish == nil {
			t.Fatal("released slot did not wake the request")
		}
		finish()
	})
}

func TestWSSMuxCapacityRetriesAfterTemporaryUpgradeFailure(t *testing.T) {
	for _, tt := range []struct {
		name      string
		backup    bool
		expires   bool
		admission bool
		failure   string
	}{
		{name: "one route recovers"},
		{name: "another route returns a different error", backup: true},
		{name: "original deadline expires", expires: true},
		{name: "upgrade times out while the request is live", failure: "timeout"},
		{name: "upgrade times out with no time to retry", failure: "timeout", expires: true},
		{name: "socket closes before HTTP response", failure: "eof"},
		{name: "socket resets before HTTP response", failure: "reset"},
		{name: "truncated HTTP response followed by a backup failure", failure: "truncated", backup: true},
		{name: "interrupted upgrade with an expiring request", failure: "eof", expires: true},
		{name: "forbidden upgrade", failure: "forbidden"},
		{name: "socket closes before admission confirmation", admission: true, failure: "eof"},
		{name: "socket closes during admission confirmation", admission: true, failure: "truncated"},
		{name: "TCP closes during admission before the first byte", admission: true, failure: "truncated TLS"},
		{name: "TCP closes during admission after the confirmation byte", admission: true, failure: "truncated TLS after byte"},
		{name: "invalid admission confirmation", admission: true, failure: "invalid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const token = "temporary-upgrade-test-token"
			upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
			attempts := make(chan time.Time, 3)
			var count atomic.Int32
			primary := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts <- time.Now()
				first := count.Add(1) == 1
				if first && !tt.admission {
					switch tt.failure {
					case "timeout":
						<-r.Context().Done()
					case "eof", "reset", "truncated":
						conn, rw, err := http.NewResponseController(w).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						defer conn.Close()
						if tt.failure == "reset" {
							wire := conn.(*tls.Conn).NetConn().(*net.TCPConn)
							if err := wire.SetLinger(0); err != nil {
								t.Error(err)
							}
							wire.Close()
						}
						if tt.failure == "truncated" {
							if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"); err != nil {
								t.Error(err)
								return
							}
							if err := rw.Flush(); err != nil {
								t.Error(err)
							}
						}
					case "forbidden":
						http.Error(w, "forbidden", http.StatusForbidden)
					default:
						http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
					}
					return
				}
				proof, err := network.WSSServerAnswer(r.TLS, token)
				if err != nil {
					t.Error(err)
					return
				}
				headers := http.Header{network.WSSServerProofHeader: []string{proof}}
				if tt.admission {
					headers.Set(network.WSMuxAdmissionHeader, "1")
				}
				conn, err := upgrader.Upgrade(w, r, headers)
				if err != nil {
					return
				}
				defer conn.Close()
				if first && tt.admission {
					switch tt.failure {
					case "truncated":
						// Write the binary frame header and disconnect before its payload.
						_, err = conn.NetConn().Write([]byte{0x82, 1})
					case "truncated TLS", "truncated TLS after byte":
						frame := []byte{0x82, 1}
						if tt.failure == "truncated TLS after byte" {
							frame = []byte{0x82, 2, 1}
						}
						if _, err = conn.NetConn().Write(frame); err == nil {
							// Close TCP in the next TLS record so the reader gets io.ErrUnexpectedEOF.
							wire := conn.NetConn().(*tls.Conn).NetConn()
							_, writeErr := wire.Write([]byte{0x17, 0x03}) // partial TLS application record header
							err = errors.Join(writeErr, wire.Close())
						}
					case "invalid":
						err = conn.WriteMessage(websocket.BinaryMessage, []byte{0})
					}
					if err != nil {
						t.Error(err)
					}
					return
				}
				if tt.admission {
					if err := conn.WriteMessage(websocket.BinaryMessage, []byte{1}); err != nil {
						t.Error(err)
						return
					}
				}
				_, _ = io.Copy(io.Discard, network.WSMuxStream(conn))
			}))
			defer primary.Close()
			primaryAddr := primary.Listener.Addr().String()
			endpoints := network.NewEndpoints(primaryAddr)
			var backupCount atomic.Int32
			var backupAddr string
			if tt.backup {
				backup := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					backupCount.Add(1)
					http.Error(w, "forbidden", http.StatusForbidden)
				}))
				defer backup.Close()
				backupAddr = backup.Listener.Addr().String()
				endpoints = network.NewEndpoints(primaryAddr, backupAddr)
			}
			cfg := smux.DefaultConfig()
			dialTimeout := time.Second
			if tt.failure == "timeout" {
				dialTimeout = 400 * time.Millisecond
			}
			client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
				Endpoints: endpoints, Token: token, ConnPoolSize: 1, MaxSessions: 4, DialTimeOut: dialTimeout,
				MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
			}, silentLogger())
			client.confirmAdmission = tt.admission
			defer func() { cancel(); client.WaitStopped() }()
			// A satisfied floor cannot supply a separate retry.
			atomic.StoreInt32(&client.poolConnections, 1)
			if tt.backup {
				// The backup's earlier failure gives it the longer cooldown on this round.
				client.dataRoutes.routes = map[string]wsMuxDataRoute{backupAddr: {
					retryAt: time.Now().Add(-time.Second), failureStreak: 1,
				}}
			}

			received := time.Now()
			if tt.expires {
				received = received.Add(-controlwire.ForwardPairingTimeout + 600*time.Millisecond)
			}
			deadline := received.Add(controlwire.ForwardPairingTimeout)
			client.control().asked(received)
			select {
			case <-attempts:
			case <-ctx.Done():
				t.Fatal("the first requested data upgrade never started")
			}
			eventuallyTrue(t, "the route entered cooldown", func() bool {
				stats := client.dataRoutes.snapshot([]string{primaryAddr})
				return len(stats) == 1 && !stats[0].RetryAt.IsZero()
			})
			route := client.dataRoutes.snapshot([]string{primaryAddr})[0]
			if tt.failure == "timeout" && route.LastFailure != "dial deadline exceeded" {
				t.Fatalf("the stalled upgrade returned %q, want a dial timeout", route.LastFailure)
			}
			retryAt := route.RetryAt
			if tt.expires || tt.failure == "forbidden" || tt.failure == "invalid" {
				client.state.Wait()
				if count.Load() != 1 {
					t.Fatal("the request started a second upgrade after expiry or rejection")
				}
				return
			}
			select {
			case second := <-attempts:
				if second.Before(retryAt) || !second.Before(deadline) {
					t.Fatalf("recovery attempt at %v fell outside %v to %v", second, retryAt, deadline)
				}
			case <-ctx.Done():
				t.Fatal("the second requested data upgrade never started")
			}
			eventuallyTrue(t, "the recovered carrier joined the pool", func() bool {
				return atomic.LoadInt32(&client.poolConnections) == 2
			})
			if tt.backup && backupCount.Load() != 1 {
				t.Fatalf("backup received %d upgrades, want one", backupCount.Load())
			}
		})
	}
}
