package metrics

import (
	"context"
	"sync/atomic"
	"time"
)

// What the connection pool is actually doing.
//
// The pool is allowed to outgrow the size that was configured for it: it adds
// connections when the server asks for them faster than it supplies them, and —
// since the throughput trigger — when the connections it already has are each
// carrying enough to suggest another would help. Both are bounded, and both are
// invisible.
//
// That invisibility is a problem of its own. Somebody who set a pool of 8 and
// sees thirty-odd connections to their server has no way to tell a working
// tunnel under load from a leak, and the honest answer — "it grew on purpose,
// here is the throughput that grew it" — is already computed once a second and
// then thrown away.
//
// One tunnel runs per process, so a single set of values needs no key. Nothing
// is reported by the transports that do not scale a pool (the server side, the
// datagram listeners), and a zero configured size is what "this tunnel has no
// pool" looks like — the panel then shows nothing rather than "0 of 0".

var (
	clientPool     atomic.Pointer[PoolReporter]
	wsMuxAdmission atomic.Pointer[wsMuxAdmissionSource]
)

// PoolReporter owns the samples from one client generation.
type PoolReporter struct {
	ctx    context.Context
	latest atomic.Pointer[poolSample]
}

type poolSample struct {
	stats PoolStats
	data  *WSMuxDataStats
}

// RegisterPool installs the active generation's reporter. An old reporter
// can update only its own samples, and its cancellation cannot clear a successor.
func RegisterPool(ctx context.Context) *PoolReporter {
	reporter := &PoolReporter{ctx: ctx}
	if ctx.Err() == nil {
		clientPool.Store(reporter)
		context.AfterFunc(ctx, func() { clientPool.CompareAndSwap(reporter, nil) })
	}
	return reporter
}

// Report publishes the pool counters and optional WSSMux route data together.
// The reporter takes ownership of data and its routes.
func (r *PoolReporter) Report(stats PoolStats, data *WSMuxDataStats) {
	if r.ctx.Err() == nil {
		r.latest.Store(&poolSample{stats: stats, data: data})
	}
}

// ClearPool forgets the pool state on disconnect or restart, so a stale size is
// not reported as current.
func ClearPool() {
	clientPool.Store(nil)
}

// PoolState returns the reported pool state.
func PoolState() (live, target, configured, mbps int) {
	if sample := currentPoolSample(); sample != nil {
		return sample.stats.Live, sample.stats.Target, sample.stats.Configured, sample.stats.Mbps
	}
	return 0, 0, 0, 0
}

func currentPoolSample() *poolSample {
	reporter := clientPool.Load()
	if reporter == nil {
		return nil
	}
	sample := reporter.latest.Load()
	if reporter.ctx.Err() != nil || clientPool.Load() != reporter {
		return nil
	}
	return sample
}

// WSMuxDataStats separates authenticated data upgrades from the control
// connection. Idle counts established carriers without an active stream.
type WSMuxDataStats struct {
	Pending int               `json:"pending"`
	Idle    int               `json:"idle"`
	Routes  []WSMuxRouteStats `json:"routes,omitempty"`
}

type WSMuxRouteStats struct {
	Endpoint         string    `json:"endpoint"`
	LastOK           bool      `json:"last_ok"`
	Attempts         uint64    `json:"attempts"`
	Failures         uint64    `json:"failures"`
	RetryAt          time.Time `json:"retry_at,omitzero"`
	LastFailure      string    `json:"last_failure,omitempty"`
	LastFailureAt    time.Time `json:"last_failure_at,omitzero"`
	CapacityRejected uint64    `json:"capacity_rejected,omitempty"`
	CapacityRetryAt  time.Time `json:"capacity_retry_at,omitzero"`
}

type WSMuxAdmissionStats struct {
	Carriers      int              `json:"carriers"`
	MaxCarriers   int              `json:"max_carriers,omitempty"`
	Reserved      int              `json:"reserved,omitempty"`
	Rejected      uint64           `json:"rejected,omitempty"`
	QueueTimeouts uint64           `json:"queue_timeouts"`
	OpenRetries   uint64           `json:"open_retries"`
	Queue         *WSMuxQueueStats `json:"queue,omitempty"`
}

// WSMuxQueueStats describes forwarded connections waiting for a carrier.
// Rejected counts queue offers refused for capacity during this generation.
type WSMuxQueueStats struct {
	Waiting            int    `json:"waiting"`
	InteractiveWaiting int    `json:"interactive_waiting"`
	Limit              int    `json:"limit"`
	ReadyCarriers      int    `json:"ready_carriers"`
	Rejected           uint64 `json:"rejected"`
}

type wsMuxAdmissionSource struct {
	ctx  context.Context
	read func() WSMuxAdmissionStats
}

// RegisterWSMuxAdmission supplies live counters for the current server run.
// Cancelling an older run must only remove that run's source.
func RegisterWSMuxAdmission(ctx context.Context, read func() WSMuxAdmissionStats) {
	if ctx.Err() != nil {
		return
	}
	source := &wsMuxAdmissionSource{ctx: ctx, read: read}
	wsMuxAdmission.Store(source)
	context.AfterFunc(ctx, func() { wsMuxAdmission.CompareAndSwap(source, nil) })
}

func wsMuxAdmissionSnapshot() *WSMuxAdmissionStats {
	source := wsMuxAdmission.Load()
	if source == nil || source.ctx.Err() != nil {
		return nil
	}
	stats := source.read()
	if source.ctx.Err() != nil || wsMuxAdmission.Load() != source {
		return nil
	}
	return &stats
}
