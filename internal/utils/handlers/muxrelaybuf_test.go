package handlers

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
)

func TestWSMuxRelayBudgetIsSharedAndBounded(t *testing.T) {
	budgets := make([]MuxRelayBufferBudget, 24)
	var workers sync.WaitGroup
	for i := range budgets {
		for range 4 {
			workers.Go(func() {
				for budgets[i].reserve(relayBufferSize) {
				}
			})
		}
	}
	workers.Wait()
	for i := range budgets {
		if got := budgets[i].grown.Load(); got > muxRelaySessionGrowthLimit {
			t.Errorf("session %d reserved %d bytes", i, got)
		}
	}
	if got := muxRelayProcessGrowth.Load(); got != muxRelayProcessGrowthLimit {
		t.Errorf("process reserved %d bytes, want %d", got, muxRelayProcessGrowthLimit)
	}
	for i := range budgets {
		for budgets[i].grown.Load() > 0 {
			budgets[i].release(relayBufferSize)
		}
	}
	if got := muxRelayProcessGrowth.Load(); got != 0 {
		t.Fatalf("process retained %d bytes of growth credit", got)
	}
}

func TestWSMuxRelayResizeChargesOnlyCheckedOutBuffer(t *testing.T) {
	var budget MuxRelayBufferBudget
	other := muxRelaySessionGrowthLimit - relayBufferSize
	if !budget.reserve(other) {
		t.Fatal("could not reserve shared growth budget")
	}
	defer budget.release(other)

	buffer := newMuxRelayCopyBuffer(&budget)
	defer buffer.release()
	for _, size := range []int{smallRelayBufferSize, relayBufferSize, smallRelayBufferSize, quietMuxRelayBufferSize} {
		buffer.replaceMuxBuffer(size, true)
		if got := len(*buffer.p); got != size {
			t.Fatalf("resize = %d bytes, want %d", got, size)
		}
		if got, want := budget.grown.Load(), int64(other+muxRelayBufferCharge(size)); got != want {
			t.Fatalf("session charged %d bytes after resize, want %d", got, want)
		}
	}
}

func TestWSMuxRelayRespondsToTrafficCongestionAndPressure(t *testing.T) {
	var budget MuxRelayBufferBudget
	buffer := newMuxRelayCopyBuffer(&budget)
	defer buffer.release()
	now := time.Now()
	step := func(n int, writeTime time.Duration, pressure bool, want int) {
		t.Helper()
		buffer.tuneMuxBuffer(n, len(*buffer.p), now, now.Add(writeTime), pressure)
		now = now.Add(writeTime + time.Millisecond)
		if got := len(*buffer.p); got != want {
			t.Fatalf("buffer after read of %d and write of %v = %d, want %d", n, writeTime, got, want)
		}
		expected := int64(0)
		if want > quietMuxRelayBufferSize {
			expected = int64(want)
		}
		if got := budget.grown.Load(); got != expected {
			t.Fatalf("session charged %d, want %d", got, expected)
		}
	}
	step(127, 0, false, quietMuxRelayBufferSize)
	step(quietMuxRelayBufferSize, muxRelaySlowWrite, false, quietMuxRelayBufferSize)
	step(quietMuxRelayBufferSize, 0, false, quietMuxRelayBufferSize)
	now = now.Add(muxRelayGrowthRetry)
	step(quietMuxRelayBufferSize, 0, false, smallRelayBufferSize)
	step(smallRelayBufferSize, 0, false, relayBufferSize)
	for range muxRelayQuietReads - 1 {
		step(1024, 0, false, relayBufferSize)
	}
	step(1024, 0, false, smallRelayBufferSize)
	step(smallRelayBufferSize, 0, true, quietMuxRelayBufferSize)
	step(quietMuxRelayBufferSize, 0, true, quietMuxRelayBufferSize)
	now = now.Add(muxRelayGrowthRetry)
	step(quietMuxRelayBufferSize, 0, false, smallRelayBufferSize)
	now = now.Add(muxRelayIdle)
	step(smallRelayBufferSize, 0, false, relayBufferSize)
	now = now.Add(muxRelayIdle)
	step(127, 0, false, quietMuxRelayBufferSize)
}

func TestWSMuxRelayReleaseDetachesBufferAndRestoresBudget(t *testing.T) {
	var budget MuxRelayBufferBudget
	buffer := newMuxRelayCopyBuffer(&budget)
	buffer.replaceMuxBuffer(relayBufferSize, true)
	charged := budget.grown.Load()
	buffer.release()
	if buffer.p != nil {
		t.Fatal("relay kept a pointer to a buffer it returned to the pool")
	}
	if charged != relayBufferSize || budget.grown.Load() != 0 {
		t.Fatalf("release changed the growth charge from %d to %d", charged, budget.grown.Load())
	}
}

func TestWSMuxRelayKeepsBufferWhenReadsWouldFillQuietBuffer(t *testing.T) {
	var budget MuxRelayBufferBudget
	buffer := newMuxRelayCopyBuffer(&budget)
	defer buffer.release()

	now := time.Now()
	buffer.tuneMuxBuffer(quietMuxRelayBufferSize, quietMuxRelayBufferSize, now, now, false)
	for range muxRelayQuietReads * 2 {
		now = now.Add(time.Millisecond)
		buffer.tuneMuxBuffer(3<<10, smallRelayBufferSize, now, now, false)
		if got := len(*buffer.p); got != smallRelayBufferSize {
			t.Fatalf("steady 3 KiB reads fell back to the %d-byte buffer", got)
		}
	}
}

func BenchmarkWSMuxIdleRelayBuffers(b *testing.B) {
	const directions = 2000 // two directions on each of 1000 idle relays
	buffers := make([]relayCopyBuffer, directions)
	var budget MuxRelayBufferBudget
	var retained int
	b.ReportAllocs()
	for b.Loop() {
		retained = 0
		for i := range buffers {
			buffers[i] = newMuxRelayCopyBuffer(&budget)
			retained += len(*buffers[i].p)
		}
		for i := range buffers {
			buffers[i].release()
		}
	}
	b.ReportMetric(float64(retained), "held-B/op")
}

func TestWSMuxRelayForwardsWithoutSessionGrowthCredit(t *testing.T) {
	var budget MuxRelayBufferBudget
	for range muxRelaySessionGrowthLimit / relayBufferSize {
		if !budget.reserve(relayBufferSize) {
			t.Fatal("could not fill session growth budget")
		}
		t.Cleanup(func() { budget.release(relayBufferSize) })
	}
	want := bytes.Repeat([]byte("forward at minimum"), 8192)
	from, to := &sizedReadConn{data: want}, &completedWriteConn{}
	transferDataFramed(from, to, quietLogger(), nil, 0, false, 32752, &budget, nil)
	for _, readSize := range from.sizes {
		if readSize != quietMuxRelayBufferSize {
			t.Fatalf("relay read %d bytes without growth credit", readSize)
		}
	}
	if !bytes.Equal(to.received, want) {
		t.Fatal("relay changed data while the session had no growth credit")
	}
}

func TestWSMuxRelayReclaimsIdleTCPBufferAndResumesSameStream(t *testing.T) {
	for _, tc := range []struct {
		version int
		wrapped bool
	}{{1, false}, {2, false}, {2, true}} {
		t.Run(fmt.Sprintf("version=%d/wrapped=%t", tc.version, tc.wrapped), func(t *testing.T) {
			sender, receiver := muxRelaySource(t, tc.version)
			source, peer := muxTCPDestination(t)
			if tc.wrapped {
				source = relayTraceConn{source}
			}
			var budget MuxRelayBufferBudget
			done := make(chan struct{})
			go func() {
				defer close(done)
				TCPConnectionHandler(t.Context(), false, source, sender, quietLogger(), nil, 0, false,
					RelayReadFrames{From: 32752, Budget: &budget})
			}()
			deadline := time.Now().Add(5 * time.Second)
			if err := receiver.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if err := peer.SetWriteDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			body := make([]byte, 512<<10)
			for i := range body {
				body[i] = byte(i % 251)
			}
			written := make(chan error, 1)
			go func() { _, err := peer.Write(body); written <- err }()
			got := make([]byte, len(body))
			if _, err := io.ReadFull(receiver, got); err != nil || !bytes.Equal(got, body) {
				t.Fatalf("bulk payload changed: %v", err)
			}
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			if got := budget.grown.Load(); got == 0 {
				t.Fatal("bulk relay did not grow")
			}
			for limit := time.Now().Add(3 * muxRelayIdle); budget.grown.Load() != 0; {
				if time.Now().After(limit) {
					t.Fatal("idle relay kept its large buffer")
				}
				time.Sleep(10 * time.Millisecond)
			}
			tail := []byte("same stream after idle")
			if _, err := peer.Write(tail); err != nil {
				t.Fatal(err)
			}
			if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(receiver)
			if err != nil || !bytes.Equal(got, tail) {
				t.Fatalf("resumed payload = %q, err = %v", got, err)
			}
			if err := receiver.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("relay remained active after TCP half-close")
			}
		})
	}
}

func TestWSMuxRelayReclaimsIdleV1ReceiveBuffer(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			sender, source := muxRelaySource(t, version)
			destination, peer := muxTCPDestination(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			budget := NewMuxRelayBufferBudget(version)
			done := make(chan struct{})
			go func() {
				defer close(done)
				TCPConnectionHandler(ctx, false, metrics.CountedConn(source), destination, quietLogger(), nil, 0, false,
					RelayReadFrames{To: 32752, Budget: budget})
			}()
			deadline := time.Now().Add(8 * time.Second)
			_ = sender.SetWriteDeadline(deadline)
			_ = peer.SetReadDeadline(deadline)
			payload := bytes.Repeat([]byte{1, 2, 3, 4}, 128<<10)
			if _, err := sender.Write(payload); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(peer, got); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("bulk receive changed: %v", err)
			}
			before := budget.grown.Load()
			if before < smallRelayBufferSize {
				t.Fatalf("relay retained %d buffer bytes after a bulk transfer", before)
			}
			if version == 1 {
				for limit := time.Now().Add(3 * muxRelayIdle); budget.grown.Load() != 0; {
					if time.Now().After(limit) {
						t.Fatalf("idle receive buffer retained %d bytes", budget.grown.Load())
					}
					time.Sleep(10 * time.Millisecond)
				}
				t.Logf("idle receive buffer returned %d bytes of budget", before)
			} else {
				time.Sleep(muxRelayIdle + 100*time.Millisecond)
				if got := budget.grown.Load(); got != before {
					t.Fatalf("smux v2 kept %d buffer bytes while idle, want %d", got, before)
				}
			}

			tail := []byte("same TCP stream after idle")
			if _, err := sender.Write(tail); err != nil {
				t.Fatal(err)
			}
			if err := sender.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(peer)
			if err != nil || !bytes.Equal(got, tail) {
				t.Fatalf("resumed receive = %q, error %v", got, err)
			}
			if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("relay remained active after both halves closed")
			}
		})
	}
}

// Admission and backend traces wrap their TCP socket and delegate reads.
type relayTraceConn struct{ net.Conn }

func (c relayTraceConn) UnderlyingConn() net.Conn { return c.Conn }
