package transport

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
)

func TestWSSMuxBackendProbeStopsAtControlGenerationEnd(t *testing.T) {
	if !isolateDefaultResolver(t) {
		return
	}
	started, release := make(chan struct{}), make(chan struct{})
	signalStart := sync.OnceFunc(func() { close(started) })
	defer close(release)
	// This subprocess runs only this test, so the resolver also stays
	// isolated from a probe that is still unwinding after the test fails.
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		signalStart()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return nil, errors.New("test resolver released")
		}
	}}

	healthy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer healthy.Close()
	targets := []string{"wssmux-pool-probe.invalid:443", healthy.Addr().String()}
	group := backends.group(targets)
	group.next = 1 // foreground dials the live service first, while health probes the DNS name

	client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
		DialTimeOut: time.Second, ConnPoolSize: 1}, silentLogger())
	defer client.state.Stop()
	generation := client.state.Ctx()
	owner, cancelCarrier := context.WithCancel(generation)
	defer cancelCarrier()
	opts := client.backend()
	opts.owner = owner
	conn := client.dialBackend(targets[0]+backendSep+targets[1], opts)
	if conn == nil {
		t.Fatal("foreground dial could not reach the live backend")
	}
	conn.Close()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("backend health probe did not start DNS")
	}

	cancelCarrier()
	group.mu.Lock()
	checking := group.checking
	group.mu.Unlock()
	if !checking || generation.Err() != nil {
		t.Fatal("closing one data carrier canceled the shared health probe")
	}

	client.state.Stop()
	deadline := time.Now().Add(750 * time.Millisecond)
	for {
		group.mu.Lock()
		checking, failed, last := group.checking, group.fails[0], group.lastCheck
		group.mu.Unlock()
		if !checking {
			if failed != 0 || !last.IsZero() {
				t.Fatal("a canceled health probe changed its health result or delayed the next generation")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("stopped WSSMux generation retained its backend health probe")
		}
		time.Sleep(time.Millisecond)
	}
}
