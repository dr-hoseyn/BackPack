package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"golang.org/x/time/rate"
)

func TestWSSMuxAdaptivePoolGrowthDuringSustainedTraffic(t *testing.T) {
	const floor, ceiling = 2, 3
	const token = "wssmux-adaptive-pool-growth-test-token"
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	s := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	path := newControlledPath(t, s.BindAddr)
	c := baseClientConfig("wssmux", path.addr, token, nil)
	c.ConnectionPool, c.WSMuxMaxSessions = floor, ceiling
	s.MaxReceiveBuffer, c.MaxReceiveBuffer = 32<<20, 32<<20
	s.MaxStreamBuffer, c.MaxStreamBuffer = 8<<20, 8<<20
	// Two users fit below the server's admission request threshold. Once
	// they are attached, only the client's adaptive sizing loop can grow.
	tun := runPair(t, s, c, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	collector := metrics.NewCollector("", "", "", "", nil, nil)
	waitWSSMuxRecoveryCondition(t, tunnelReadyTimeout, "configured pool floor", func() bool {
		live, target, configured, _ := metrics.PoolState()
		stats := collector.Snapshot().WSMuxAdmission
		// The proxy can still be closing a rejected upgrade. Admission
		// metrics count established carriers, while the proxy sees both.
		return live == floor && target == floor && configured == floor &&
			stats != nil && stats.Carriers == floor && len(path.transferred()) >= floor+1
	})

	users := make([]net.Conn, 0, floor)
	carriers := make(map[net.Conn]*controlledPathConn, floor)
	probe := randomPayload(t, 128<<10)
	for range floor {
		user, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { user.Close() })
		carrier := wssmuxEchoCarrier(t, path, user, probe)
		path.mu.Lock()
		flow := path.active[carrier]
		path.mu.Unlock()
		if flow == nil || carriers[carrier] != nil {
			t.Fatal("expected a live data carrier for each user")
		}
		carriers[carrier] = flow
		users = append(users, user)
	}

	// Limit only the proxy's reads from the client on the two data carriers.
	// A small receive window and continuously echoed payload keep those TCP
	// send queues under pressure while the control connection stays responsive.
	for carrier, flow := range carriers {
		if err := carrier.(*net.TCPConn).SetReadBuffer(16 << 10); err != nil {
			t.Fatal(err)
		}
		flow.pace.Store(rate.NewLimiter(1<<20, 64<<10))
	}

	payload := randomPayload(t, 8<<20)
	done := make(chan error, len(users))
	var transfers sync.WaitGroup
	t.Cleanup(func() {
		for _, user := range users {
			user.Close()
		}
		transfers.Wait()
	})
	for _, user := range users {
		if err := user.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
			t.Fatal(err)
		}
		transfers.Go(func() { done <- verifyWSSMuxPoolGrowthTransfer(user, payload) })
	}
	waitWSSMuxRecoveryCondition(t, 12*time.Second, "adaptive repair target and admitted third carrier", func() bool {
		live, target, configured, _ := metrics.PoolState()
		stats := collector.Snapshot().WSMuxAdmission
		return live == ceiling && target == ceiling && configured == floor &&
			stats != nil && stats.Carriers == ceiling && len(path.transferred()) == ceiling+1
	})
	// Release the artificial bottleneck once the third carrier is admitted.
	// The outstanding echo must finish on the original user connections.
	for carrier, flow := range carriers {
		flow.pace.Store(nil)
		if err := carrier.(*net.TCPConn).SetReadBuffer(1 << 20); err != nil {
			t.Fatal(err)
		}
	}
	for range users {
		if err := <-done; err != nil {
			t.Fatalf("active forward during growth: %v", err)
		}
	}
	after := path.transferred()
	for carrier := range carriers {
		if _, ok := after[carrier]; !ok {
			t.Fatal("pool growth replaced a live carrier")
		}
	}
}

func verifyWSSMuxPoolGrowthTransfer(user net.Conn, payload []byte) error {
	written := make(chan error, 1)
	go func() {
		_, err := io.Copy(user, bytes.NewReader(payload))
		written <- err
	}()
	reply := make([]byte, len(payload))
	if n, err := io.ReadFull(user, reply); err != nil {
		user.Close()
		<-written
		return fmt.Errorf("read %d/%d echoed bytes: %w", n, len(reply), err)
	}
	if err := <-written; err != nil {
		return err
	}
	if !bytes.Equal(reply, payload) {
		return errors.New("echo payload mismatch")
	}
	return nil
}
