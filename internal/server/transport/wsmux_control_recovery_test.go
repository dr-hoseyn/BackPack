package transport

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

func TestWSSMuxAdmissionMetricsExpireWithGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
		s.config.MaxSessions = 4
		g := s.newGen(s.run.context())
		g.queueTimeouts.Store(3)
		atomic.StoreInt32(&s.sessionCounter, 1)
		g.admissionSlots <- struct{}{}
		done := make(chan struct{})
		go func() { defer close(done); s.handleLoop(g) }()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		collector := metrics.NewCollector("", "", "wssmux", "server", nil, nil)
		if got := collector.Snapshot().WSMuxAdmission; got == nil ||
			got.QueueTimeouts != 3 || got.Carriers != 1 || got.MaxCarriers != 4 || got.Reserved != 1 {
			t.Fatalf("active WSSMux generation did not report its queue: %+v", got)
		}
		g.queueTimeouts.Add(1)
		if got := collector.Snapshot().WSMuxAdmission; got == nil || got.QueueTimeouts != 4 {
			t.Fatalf("snapshot did not read the current counter: %+v", got)
		}

		cancel()
		<-done
		if got := collector.Snapshot().WSMuxAdmission; got != nil {
			t.Fatalf("stopped generation still reported admission statistics: %+v", got)
		}
	})
}

// Exercise the actual TLS listener, control seat and recovery callback. A
// peer that drains heartbeats but never echoes them must not stay connected
// merely because the server's writes continue to succeed.
func TestWSSMuxSilentControlVacatesSeatWithoutRestartingListener(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	generation := s.run.context()
	g := s.newGen(generation)
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})

	dial := func() *websocket.Conn {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			conn, err := network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", "/channel",
				time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
			if err == nil {
				return conn
			}
			if time.Now().After(deadline) {
				t.Fatalf("control handshake failed: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	conn := dial()
	defer conn.Close()
	// The HTTP upgrade response can arrive before the handler installs the seat.
	deadline := time.Now().Add(time.Second)
	for !s.Running() {
		if time.Now().After(deadline) {
			t.Fatal("authenticated control channel never acquired the seat")
		}
		time.Sleep(time.Millisecond)
	}
	owner := g.seat.client()
	var received atomic.Int32
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
			received.Add(1)
		}
	}()
	select {
	case <-owner.Done():
	case <-time.After(35 * time.Second):
		t.Fatal("silent TLS control peer retained its seat")
	}
	select {
	case <-drained:
	case <-time.After(2 * time.Second):
		t.Fatal("vacating the seat did not close its control socket")
	}
	if received.Load() < 2 {
		t.Fatal("fixture did not drain successful outbound heartbeats")
	}
	if generation.Err() != nil || s.run.context() != generation {
		t.Fatal("control silence restarted the tunnel listener")
	}

	replacement := dial()
	defer replacement.Close()
	_ = replacement.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := replacement.ReadMessage(); err != nil {
		t.Fatalf("listener did not serve the replacement control peer: %v", err)
	}
}

func TestWSSMuxRejectsCarriersAboveLimitAndReleasesCapacity(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	s.config.MaxSessions = 1
	g := s.newGen(s.run.context())
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})
	dial := func(path string, opts ...network.WSDialOption) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", path,
			time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0, opts...)
	}
	wait := func(ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ready() {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for WSSMux state")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	var control *websocket.Conn
	wait(func() bool {
		control, _ = dial("/channel")
		return control != nil
	})
	defer control.Close()
	wait(s.Running)
	dialData := func() (*websocket.Conn, error) {
		return dial("/tunnel", &network.WSMuxOptions{PoolSize: 1})
	}
	first, err := dialData()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if second, err := dialData(); err == nil {
		second.Close()
		t.Fatal("data carrier exceeded the physical admission limit")
	}
	first.Close()
	wait(func() bool { return len(g.admissionSlots) == 0 })
	replacement, err := dialData()
	if err != nil {
		t.Fatalf("released capacity rejected a new carrier: %v", err)
	}
	replacement.Close()
}

func TestWSSMuxWaitsForAdmissionConfirmationBeforeSchedulingACarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1}, silentLogger())
		s.status.set("Connected (wssmux)")
		g := s.newGen(ctx)
		go s.handleLoop(g)

		enqueue := func(owner context.Context, confirmation <-chan bool) *smux.Session {
			t.Helper()
			local, peer := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			cfg := smux.DefaultConfig()
			cfg.KeepAliveDisabled = true
			session, err := smux.Client(local, cfg)
			if err != nil {
				local.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() { session.Close() })
			if !enqueueMuxEntry(g.tunnelChannel, pooledMuxSession{Session: session, owner: owner, confirmation: confirmation}) {
				t.Fatal("carrier was rejected by the pool queue")
			}
			return session
		}
		checkReady := func(want int32) {
			t.Helper()
			synctest.Wait()
			g.localChannel.mu.Lock()
			waiters := len(g.localChannel.readyWaiters)
			g.localChannel.mu.Unlock()
			if carriers := atomic.LoadInt32(&s.sessionCounter); carriers != want || waiters != int(want) {
				t.Fatalf("got %d counted carriers and %d ready waiters, want %d", carriers, waiters, want)
			}
			if s.DataReady() != (want > 0) {
				t.Fatalf("data readiness disagrees with %d admitted carriers", want)
			}
		}

		confirmed := make(chan bool, 1)
		enqueue(ctx, confirmed)
		checkReady(0)
		enqueue(ctx, nil)
		checkReady(1)
		confirmed <- true
		checkReady(2)

		failed := make(chan bool, 1)
		abandoned := enqueue(ctx, failed)
		checkReady(2)
		failed <- false
		checkReady(2)
		if !abandoned.IsClosed() {
			t.Fatal("carrier whose acknowledgement failed was left open")
		}

		owner, replaceOwner := context.WithCancel(ctx)
		lateConfirmation := make(chan bool, 1)
		replaced := enqueue(owner, lateConfirmation)
		checkReady(2)
		replaceOwner()
		lateConfirmation <- true
		checkReady(2)
		if !replaced.IsClosed() {
			t.Fatal("carrier belonging to the replaced owner was left open")
		}
	})
}

func TestWSSMuxDeliversAnAcknowledgedCarrierThatClosesBeforeHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		local, peer := net.Pipe()
		defer peer.Close()
		cfg := smux.DefaultConfig()
		cfg.KeepAliveDisabled = true
		carrier, err := smux.Client(local, cfg)
		if err != nil {
			local.Close()
			t.Fatal(err)
		}
		defer carrier.Close()

		confirmation := make(chan bool, 1)
		handedOff := make(chan struct{})
		go awaitWSMuxCarrierConfirmation(ctx, pooledMuxSession{
			Session: carrier, owner: ctx, confirmation: confirmation,
		}, func() { close(handedOff) })
		synctest.Wait()
		// The socket can close after the write succeeds and before the
		// handler delivers its result.
		carrier.Close()
		synctest.Wait()
		confirmation <- true
		synctest.Wait()
		select {
		case <-handedOff:
		default:
			t.Fatal("closed carrier with a successful acknowledgement never reached the worker")
		}
	})
}

type wssMuxPausedClose struct {
	net.Conn
	resume <-chan struct{}
}

func (c wssMuxPausedClose) Close() error {
	<-c.resume
	return c.Conn.Close()
}

func TestWSSMuxAcknowledgedCarrierStartsWhileTheReadyQueueIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
		g := s.newGen(ctx)
		go s.handleLoop(g)
		newCarrier := func(pauseClose <-chan struct{}) *smux.Session {
			t.Helper()
			local, peer := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			if pauseClose != nil {
				local = wssMuxPausedClose{Conn: local, resume: pauseClose}
			}
			cfg := smux.DefaultConfig()
			cfg.KeepAliveDisabled = true
			session, err := smux.Client(local, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { session.Close() })
			return session
		}

		confirmation := make(chan bool, 1)
		g.tunnelChannel <- pooledMuxSession{Session: newCarrier(nil), owner: ctx, confirmation: confirmation}
		synctest.Wait()
		if got := atomic.LoadInt32(&s.sessionCounter); got != 0 {
			t.Fatalf("started %d carriers before confirmation, want none", got)
		}

		// Hold the dispatcher in an unrelated rejected carrier's close,
		// then fill its queue with another admission.
		resume := make(chan struct{})
		defer close(resume)
		rejected := make(chan bool, 1)
		rejected <- false
		g.tunnelChannel <- pooledMuxSession{Session: newCarrier(resume), owner: ctx, confirmation: rejected}
		synctest.Wait()
		g.tunnelChannel <- pooledMuxSession{Session: newCarrier(nil), owner: ctx}

		confirmation <- true
		synctest.Wait()
		if got := atomic.LoadInt32(&s.sessionCounter); got != 1 {
			t.Fatalf("started %d carriers after confirmation, want one", got)
		}
		if len(g.tunnelChannel) != 1 {
			t.Fatal("confirmation displaced a separate ready queue entry")
		}
	})
}

func TestWSSMuxAcknowledgesDataAdmissionAndReleasesCapacity(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	s.config.MaxSessions = 1
	g := s.newGen(s.run.context())
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})
	dial := func(path string, opts ...network.WSDialOption) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", path,
			time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0, opts...)
	}
	wait := func(ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ready() {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for WSSMux state")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	dialData := func() (*websocket.Conn, error) {
		return dial("/tunnel", &network.WSMuxOptions{PoolSize: 1, ConfirmAdmission: true})
	}
	wait(func() bool {
		probe, err := dial(network.WSProbePath)
		if err != nil {
			return false
		}
		probe.Close()
		return true
	})
	if unseated, err := dialData(); err == nil {
		unseated.Close()
		t.Fatal("data admission succeeded before the control channel was seated")
	}
	wait(func() bool { return g.admissionRejected.Load() == 1 && len(g.admissionSlots) == 0 })

	var control *websocket.Conn
	wait(func() bool {
		control, _ = dial("/channel")
		return control != nil
	})
	defer control.Close()
	wait(s.Running)
	first, err := dialData()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := dialData()
	if second != nil {
		second.Close()
	}
	if !errors.Is(err, network.ErrWSMuxCapacity) {
		t.Fatalf("expected a capacity rejection, got %v", err)
	}
	first.Close()
	wait(func() bool { return len(g.admissionSlots) == 0 })
	replacement, err := dialData()
	if err != nil {
		t.Fatalf("released capacity rejected a new carrier: %v", err)
	}
	replacement.Close()
}

func TestWSSMuxAdmissionConfirmationHasItsOwnCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	s.config.ChannelSize = 1
	s.config.MaxSessions = 0
	g := s.newGen(s.run.context())
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})

	dial := func(path string, opts ...network.WSDialOption) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", path,
			time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0, opts...)
	}
	var control *websocket.Conn
	for !s.Running() {
		if control == nil {
			control, _ = dial("/channel")
			if control != nil {
				defer control.Close()
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("control connection never acquired the seat")
		case <-time.After(time.Millisecond):
		}
	}

	select {
	case g.confirmSlots <- struct{}{}:
	default:
		t.Fatal("confirmation slot was unavailable before admission")
	}
	dialConfirmed := func() (*websocket.Conn, error) {
		return dial("/tunnel", &network.WSMuxOptions{PoolSize: 1, ConfirmAdmission: true})
	}
	blocked, err := dialConfirmed()
	if blocked != nil {
		blocked.Close()
	}
	if !errors.Is(err, network.ErrWSMuxCapacity) {
		t.Fatalf("confirmation at capacity returned %v, want the admission rejection", err)
	}

	legacy, err := dial("/tunnel", &network.WSMuxOptions{PoolSize: 1})
	if err != nil {
		t.Fatalf("carrier without confirmation could not proceed: %v", err)
	}
	defer legacy.Close()

	for atomic.LoadInt32(&s.sessionCounter) != 1 {
		select {
		case <-ctx.Done():
			t.Fatal("carrier without confirmation never reached the ready pool")
		case <-time.After(time.Millisecond):
		}
	}

	<-g.confirmSlots
	confirmed, err := dialConfirmed()
	if err != nil {
		t.Fatalf("released confirmation slot did not admit another carrier: %v", err)
	}
	defer confirmed.Close()

	for len(g.confirmSlots) != 0 {
		select {
		case <-ctx.Done():
			t.Fatal("successful acknowledgement retained its confirmation slot")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestWSSMuxReportsAFullReadyQueueDuringConfirmation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	s.config.ChannelSize = 1
	g := s.newGen(s.run.context())
	// Keep the queue filled by a real upgrade without letting the worker
	// take its entry before the second handshake checks admission.
	g.serving.Do(func() {})
	s.start(g)
	t.Cleanup(func() {
		cancel()
		s.run.stop()
		s.Wait(context.Background())
	})

	dial := func(path string, opts ...network.WSDialOption) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", path,
			time.Second, time.Second, true, s.config.Token, config.WSSMUX, false, 1, 0, 0, 0, opts...)
	}
	wait := func(ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatal("timed out waiting for WSSMux admission")
			case <-time.After(time.Millisecond):
			}
		}
	}
	var control *websocket.Conn
	wait(func() bool { control, _ = dial("/channel"); return control != nil })
	defer control.Close()
	wait(s.Running)

	dialData := func() (*websocket.Conn, error) {
		return dial("/tunnel", &network.WSMuxOptions{PoolSize: 1, ConfirmAdmission: true})
	}
	first, err := dialData()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	wait(func() bool { return len(g.confirmSlots) == 0 })
	if len(g.tunnelChannel) != 1 {
		t.Fatal("first acknowledgement did not fill the ready queue")
	}
	rejected, err := dialData()
	if rejected != nil {
		rejected.Close()
	}
	if !errors.Is(err, network.ErrWSMuxCapacity) {
		t.Fatalf("full ready queue returned %v, want the capacity rejection", err)
	}
	wait(func() bool { return len(g.confirmSlots) == 0 })
	(<-g.tunnelChannel).Close()
	replacement, err := dialData()
	if err != nil {
		t.Fatalf("released queue slot rejected another carrier: %v", err)
	}
	replacement.Close()
}
