package transport

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

func TestRunStopWaitsForGenerationPublication(t *testing.T) {
	var run runState
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run.set(ctx, cancel)

	entered, release := make(chan struct{}), make(chan struct{})
	finishUpdate := sync.OnceFunc(func() { close(release) })
	defer finishUpdate()
	updated := make(chan bool, 1)
	go func() {
		updated <- run.updateCurrent(ctx, func() {
			close(entered)
			<-release
		})
	}()
	<-entered
	stopping, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		close(stopping)
		run.stop()
		close(stopped)
	}()
	<-stopping
	select {
	case <-stopped:
		t.Fatal("stop returned before the current generation finished publishing")
	case <-time.After(30 * time.Millisecond):
	}
	finishUpdate()
	if !<-updated {
		t.Fatal("the in-flight update was rejected")
	}
	<-stopped
	if run.updateCurrent(ctx, func() {}) {
		t.Fatal("a stopped generation could still publish state")
	}
}

func TestWSSMuxRestartRejectsAControlClaimStillVacatingItsOldSeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	server := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
	t.Cleanup(func() { cancel(); server.run.stop(); server.Wait(context.Background()) })
	oldGen := server.newGen(server.run.context())
	oldGen.serving.Do(func() {}) // Leave its queued carrier to vacate.
	oldHandler := server.tunnelHTTPServer(oldGen).Handler
	var claims atomic.Int32
	claimDone := make(chan struct{})
	oldListener := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if claims.Add(1) == 2 {
			defer close(claimDone)
		}
		oldHandler.ServeHTTP(w, r)
	}))
	defer oldListener.Close()

	dial := func(addr string) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, nil, addr, "", "/channel",
			time.Second, time.Second, true, server.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
	}
	waitInstalled := func(client *websocket.Conn) {
		t.Helper()
		for {
			if current := server.controlChannel.Get(); current != nil &&
				current.RemoteAddr().String() == client.LocalAddr().String() && server.Running() {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal("control connection never took the seat")
			case <-time.After(time.Millisecond):
			}
		}
	}
	first, err := dial(oldListener.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	waitInstalled(first)

	left, right := net.Pipe()
	defer right.Close()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	queued, err := smux.Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer queued.Close()
	discarding, release := make(chan struct{}), make(chan struct{})
	releaseDiscard := sync.OnceFunc(func() { close(release) })
	defer releaseDiscard()
	oldGen.tunnelChannel <- pooledMuxSession{Session: queued, owner: oldGen.seat.client(), onDiscard: func() {
		close(discarding)
		<-release
	}}
	stale, err := dial(oldListener.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	select {
	case <-discarding:
	case <-ctx.Done():
		t.Fatal("old control claim did not start vacating the previous seat")
	}

	server.Restart()
	var current *websocket.Conn
	for current == nil {
		current, err = dial(server.config.BindAddr)
		if current == nil {
			select {
			case <-ctx.Done():
				t.Fatalf("new generation did not open its listener: %v", err)
			case <-time.After(time.Millisecond):
			}
		}
	}
	defer current.Close()
	waitInstalled(current)
	want := server.controlChannel.Get()
	releaseDiscard()
	select {
	case <-claimDone:
	case <-ctx.Done():
		t.Fatal("old control claim did not leave the handler")
	}
	if got := server.controlChannel.Get(); got != want {
		t.Fatal("claim from the stopped generation overwrote the current control connection")
	}
	if !server.Running() {
		t.Fatal("the old seat's cleanup cleared the current generation's status")
	}
	server.start(oldGen)
	if !server.Running() {
		t.Fatal("delayed startup from the old generation cleared the current status")
	}

	_ = stale.SetReadDeadline(time.Now().Add(time.Second))
	for {
		_, _, err := stale.ReadMessage()
		if err == nil {
			continue
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			t.Fatal("stale claim left its hijacked socket open")
		}
		break
	}
}

type delayedWSSMuxListenerClose struct {
	net.Listener
	accepting, closing func()
	resume             <-chan struct{}
}

func (l *delayedWSSMuxListenerClose) Accept() (net.Conn, error) {
	l.accepting()
	return l.Listener.Accept()
}

func (l *delayedWSSMuxListenerClose) Close() error {
	err := l.Listener.Close()
	l.closing()
	<-l.resume
	return err
}

func TestWSSMuxDelayedListenerCleanupKeepsTheReplacementControlSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer ln.Close()
	server := listenerRecoveryServer(t, config.WSSMUX, ln.Addr().String(), ctx)
	t.Cleanup(func() { cancel(); server.run.stop(); server.Wait(context.Background()) })
	old := server.run.context()
	tlsCfg, err := network.ServerTLSConfig(server.tlsSettings(), server.logger.Warnf)
	if err != nil {
		t.Fatal(err)
	}
	accepting, closing, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	listener := &delayedWSSMuxListenerClose{
		Listener: ln, resume: resume, accepting: sync.OnceFunc(func() { close(accepting) }),
		closing: sync.OnceFunc(func() { close(closing) }),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Model cleanup that runs past the listener wait budget.
		server.serveWebSocketListener(old, &http.Server{TLSConfig: tlsCfg}, listener, config.WSSMUX,
			&server.controlChannel, server.startAfterRestart)
	}()
	select {
	case <-accepting:
	case <-ctx.Done():
		t.Fatal("old listener did not start")
	}

	server.Restart()
	select {
	case <-closing:
	case <-ctx.Done():
		t.Fatal("old listener did not begin shutdown")
	}
	var current *websocket.Conn
	for current == nil {
		current, err = network.WebSocketDialer(ctx, nil, server.config.BindAddr, "", "/channel",
			time.Second, time.Second, true, server.config.Token, config.WSSMUX, false, 1, 0, 0, 0)
		if current == nil {
			select {
			case <-ctx.Done():
				t.Fatalf("new generation did not open its listener: %v", err)
			case <-time.After(time.Millisecond):
			}
		}
	}
	defer current.Close()
	link := controlwire.WS(current)
	_ = link.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := link.Receive(); err != nil {
		t.Fatalf("replacement control did not start: %v", err)
	}
	release()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("old listener did not finish shutting down")
	}
	pong := false
	current.SetPongHandler(func(string) error {
		pong = true
		return nil
	})
	deadline := time.Now().Add(time.Second)
	if err := current.WriteControl(websocket.PingMessage, []byte("after listener cleanup"), deadline); err != nil {
		t.Fatalf("replacement control could not send a ping: %v", err)
	}
	_ = link.SetReadDeadline(deadline)
	for !pong {
		if _, err := link.Receive(); err != nil {
			t.Fatalf("old listener cleanup closed the replacement control: %v", err)
		}
	}
}
