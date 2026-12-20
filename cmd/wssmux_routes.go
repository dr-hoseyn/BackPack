package cmd

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
)

type rustRouting struct {
	initial   string
	addresses []string
	spread    bool
	probe     func(context.Context, string, int) network.EndpointScore
}

func newRustRouting(c *config.ClientConfig, addresses []string) *rustRouting {
	if len(addresses) < 2 || (!c.HealthFailover && !c.LoadBalance && len(c.WSSMuxRoutes) == 0) {
		return nil
	}
	r := &rustRouting{addresses: addresses, spread: c.LoadBalance && !c.HealthFailover}
	if c.HealthFailover {
		opts := &network.WSSClientOptions{ServerName: c.WSSServerName, HTTP11Only: true, Routes: c.WSSMuxRoutes}
		r.probe = network.WebSocketHealthProbe(nil, c.EdgeIP, c.Token, config.WSSMUX, false, 0, opts)
	}
	return r
}

// Send only authenticated numeric peers and their own certificate pins over
// the private admin pipe. The control route already has a pin in the worker.
func (p *rustPlan) routeTable(parent context.Context, preferred int) string {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	rows := make([]string, len(p.hubs))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range min(4, len(rows)-1) {
		workers.Go(func() {
			for i := range jobs {
				if ctx.Err() != nil {
					return
				}
				candidate := *p
				candidate.selectHub(i)
				leaf, peer, err := candidate.peerLeaf(ctx)
				if err == nil {
					rows[i] = fmt.Sprintf(" %d,%s,%x,%x", i, peer, candidate.probe.ServerName, leaf)
				}
			}
		})
	}
loop:
	for i := range rows {
		if i == p.active {
			continue
		}
		select {
		case jobs <- i:
		case <-ctx.Done():
			break loop
		}
	}
	close(jobs)
	workers.Wait()
	return fmt.Sprintf("routes %t %d%s", p.routing.spread, preferred, strings.Join(rows, ""))
}

// Reuse the Go client's authenticated scoring and hysteresis. Only new Rust
// carriers follow a switch. Never tear down a working control connection.
func (p *rustPlan) watchRoutes(parent context.Context, w io.Writer) func() {
	ctx, cancel := context.WithCancel(parent)
	addrs := p.routing.addresses
	changed := make(chan struct{}, 1)
	endpoints := network.NewEndpoints(addrs[0], addrs[1:]...)
	endpoints.Prefer(addrs[p.active])
	var stopped <-chan struct{}
	if p.routing.probe != nil {
		endpoints.SetHealthRouting(ctx, p.routing.probe, func(_, _ string) {
			select {
			case changed <- struct{}{}:
			default:
			}
		}, true)
		stopped = endpoints.EnableHealthSteering(ctx, 5*time.Second, nil)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		last := p.routing.initial
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-changed:
			case <-ticker.C:
			}
			preferred := slices.Index(addrs, endpoints.Next())
			table := p.routeTable(ctx, preferred)
			if ctx.Err() != nil {
				return
			}
			// Keep probing for DNS and certificate changes, but avoid rebuilding
			// Rust TLS clients when pins, peers and preference are unchanged.
			if table == last {
				continue
			}
			if _, err := fmt.Fprintln(w, table); err != nil {
				return
			}
			last = table
		}
	}()
	return func() {
		cancel()
		<-done
		if stopped != nil {
			<-stopped
		}
	}
}
