package handlers

import (
	"errors"
	"net"
	"runtime/metrics"
	"sync/atomic"
	"time"
)

const (
	muxRelaySessionGrowthLimit = 2 << 20
	muxRelayProcessGrowthLimit = 32 << 20
	muxRelayIdle               = time.Second
	muxRelaySlowWrite          = 50 * time.Millisecond
	muxRelayGrowthRetry        = 250 * time.Millisecond
	muxRelayQuietReads         = 8
)

// MuxRelayBufferBudget caps the enlarged copy buffers of one physical session.
// Each direction can still forward with its quiet buffer when the budget is exhausted.
// The zero value is ready to use.
type MuxRelayBufferBudget struct {
	grown atomic.Int64

	probeMuxReads bool
}

// NewMuxRelayBufferBudget also enables idle read probes on v1 mux streams.
func NewMuxRelayBufferBudget(version int) *MuxRelayBufferBudget {
	return &MuxRelayBufferBudget{probeMuxReads: version == 1}
}

var muxRelayProcessGrowth atomic.Int64

func reserveMuxRelayBytes(used *atomic.Int64, n, limit int64) bool {
	for current := used.Load(); current+n <= limit; current = used.Load() {
		if used.CompareAndSwap(current, current+n) {
			return true
		}
	}
	return false
}

func (b *MuxRelayBufferBudget) reserve(n int) bool {
	if !reserveMuxRelayBytes(&b.grown, int64(n), muxRelaySessionGrowthLimit) {
		return false
	}
	if !reserveMuxRelayBytes(&muxRelayProcessGrowth, int64(n), muxRelayProcessGrowthLimit) {
		b.grown.Add(-int64(n))
		return false
	}
	return true
}

func (b *MuxRelayBufferBudget) release(n int) {
	if n > 0 {
		muxRelayProcessGrowth.Add(-int64(n))
		b.grown.Add(-int64(n))
	}
}

func muxRelayBufferCharge(size int) int {
	if size == quietMuxRelayBufferSize {
		return 0
	}
	return size
}

var muxRelayPressure = struct {
	start time.Time
	next  atomic.Int64
	high  atomic.Bool
}{start: time.Now()}

// Sample at most once per second across active relays. Drop large buffers
// under pressure so they can be collected at the next GC.
func muxRelayMemoryPressure(now time.Time) bool {
	elapsed := int64(now.Sub(muxRelayPressure.start))
	next := muxRelayPressure.next.Load()
	if elapsed >= next && muxRelayPressure.next.CompareAndSwap(next, elapsed+int64(time.Second)) {
		samples := [...]metrics.Sample{
			{Name: "/memory/classes/total:bytes"},
			{Name: "/memory/classes/heap/released:bytes"},
			{Name: "/gc/gomemlimit:bytes"},
		}
		metrics.Read(samples[:])
		used := samples[0].Value.Uint64() - samples[1].Value.Uint64()
		limit := samples[2].Value.Uint64()
		threshold := limit - limit/10
		if muxRelayPressure.high.Load() {
			threshold = limit - limit/5
		}
		muxRelayPressure.high.Store(used >= threshold)
	}
	return muxRelayPressure.high.Load()
}

type muxRelayCopyState struct {
	budget     *MuxRelayBufferBudget
	idleSource net.Conn
	idleErr    error
	probe      time.Time
	lastWrite  time.Time
	retryAfter time.Time
	quietReads int
}

// Idle probes interrupt a read that is waiting for data. Callers enable them
// only on raw TCP and smux v1, where a read does not send flow-control updates.
func (m *muxRelayCopyState) armIdleRead(now time.Time) {
	if m.idleSource != nil && (m.probe.IsZero() || m.probe.Sub(now) <= muxRelayIdle/2) {
		deadline := now.Add(muxRelayIdle)
		if m.idleSource.SetReadDeadline(deadline) == nil {
			m.probe = deadline
		}
	}
}

func (m *muxRelayCopyState) disarmIdleRead() {
	if !m.probe.IsZero() {
		_ = m.idleSource.SetReadDeadline(time.Time{})
		m.probe = time.Time{}
	}
}

func (m *muxRelayCopyState) idleRead(n int, err error) bool {
	return n == 0 && !m.probe.IsZero() && errors.Is(err, m.idleErr)
}

// Resize only after a complete write, or after an idle probe read no bytes.
func (b *relayCopyBuffer) replaceMuxBuffer(size int, recycle bool) {
	change := muxRelayBufferCharge(size) - muxRelayBufferCharge(len(*b.p))
	if change > 0 && !b.mux.budget.reserve(change) {
		return
	}
	// The old buffer is no longer in use before we check out the replacement.
	if recycle {
		b.recycle()
	}
	if change < 0 {
		b.mux.budget.release(-change)
	}
	switch size {
	case quietMuxRelayBufferSize:
		b.p = quietMuxRelayBuffers.Get().(*[]byte)
		b.mux.disarmIdleRead()
	case smallRelayBufferSize:
		b.p = smallRelayBuffers.Get().(*[]byte)
	case relayBufferSize:
		b.p = getRelayBuffer()
	}
	b.mux.quietReads = 0
}

func (b *relayCopyBuffer) tuneMuxBuffer(n, readSize int, readDone, writeDone time.Time, pressure bool) {
	m := &b.mux
	size := len(*b.p)
	idle := !m.lastWrite.IsZero() && readDone.Sub(m.lastWrite) >= muxRelayIdle
	m.lastWrite = writeDone
	if pressure {
		if size > quietMuxRelayBufferSize {
			b.replaceMuxBuffer(quietMuxRelayBufferSize, false)
		}
		m.retryAfter = writeDone.Add(muxRelayGrowthRetry)
		return
	}
	if idle && n < size/4 {
		if size > quietMuxRelayBufferSize {
			b.replaceMuxBuffer(quietMuxRelayBufferSize, true)
		}
		return
	}
	if writeDone.Sub(readDone) >= muxRelaySlowWrite {
		m.retryAfter = writeDone.Add(muxRelayGrowthRetry)
	}
	nextSmaller := smallRelayBufferSize
	if size == smallRelayBufferSize {
		nextSmaller = quietMuxRelayBufferSize
	}
	if size > quietMuxRelayBufferSize && n < nextSmaller {
		m.quietReads++
		if m.quietReads >= muxRelayQuietReads {
			b.replaceMuxBuffer(nextSmaller, true)
		}
		return
	}
	m.quietReads = 0
	if n == readSize && size < relayBufferSize && !writeDone.Before(m.retryAfter) {
		nextLarger := relayBufferSize
		if size == quietMuxRelayBufferSize {
			nextLarger = smallRelayBufferSize
		}
		b.replaceMuxBuffer(nextLarger, true)
		if len(*b.p) == size {
			m.retryAfter = writeDone.Add(muxRelayGrowthRetry)
		}
	}
}
