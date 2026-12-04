package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
)

func blockBackendProbeDNS(t *testing.T) <-chan struct{} {
	t.Helper()
	if !isolateDefaultResolver(t) {
		return nil
	}
	started, release := make(chan struct{}), make(chan struct{})
	signalStart := sync.OnceFunc(func() { close(started) })
	t.Cleanup(func() { close(release) })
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
	return started
}

func TestWSSMuxBackendProbeStopsAtControlGenerationEnd(t *testing.T) {
	started := blockBackendProbeDNS(t)
	if started == nil {
		return
	}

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
	checking := group.cancelCheck != nil
	group.mu.Unlock()
	if !checking || generation.Err() != nil {
		t.Fatal("closing one data carrier canceled the shared health probe")
	}

	client.state.Stop()
	deadline := time.Now().Add(750 * time.Millisecond)
	for {
		group.mu.Lock()
		checking, failed, last := group.cancelCheck != nil, group.fails[0], group.lastCheck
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

func TestBackendPoolEvictionStopsTheActiveProbe(t *testing.T) {
	started := blockBackendProbeDNS(t)
	if started == nil {
		return
	}
	generation := t.Context()
	pool := &backendPool{}
	members := []string{"evicted-backend.invalid:443", "127.0.0.1:0"}
	key := members[0] + backendSep + members[1]
	pool.candidates(generation, key)
	old := pool.group(members)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("backend health probe did not start DNS")
	}

	old.mu.Lock()
	old.lastUsed = time.Now().Add(-time.Minute)
	old.mu.Unlock()
	for i := range backendMaxGroups {
		pool.group([]string{fmt.Sprintf("127.0.0.1:%d", 10000+i), "127.0.0.1:0"})
	}
	if _, found := pool.groups[key]; found || len(pool.groups) != backendMaxGroups {
		t.Fatal("the least recently used group was not evicted")
	}

	deadline := time.Now().Add(750 * time.Millisecond)
	for {
		old.mu.Lock()
		checking, failed := old.cancelCheck != nil, old.fails[0]
		old.mu.Unlock()
		if !checking {
			if failed != 0 || generation.Err() != nil {
				t.Fatal("eviction altered backend health or canceled the generation")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("an evicted backend group kept its DNS probe alive")
		}
		time.Sleep(time.Millisecond)
	}

	// A foreground connection may still have the evicted group's pointer.
	// It can use its dial order but should not restart background work.
	if order := old.candidates(generation); len(order) != len(members) {
		t.Fatal("eviction discarded the dial order for a foreground connection")
	}
	old.mu.Lock()
	checking := old.cancelCheck != nil
	old.mu.Unlock()
	if checking {
		t.Fatal("the evicted backend group restarted probing")
	}
}
