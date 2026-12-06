package handlers

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

const halfCloseWriteSize = 4 << 10

// halfCloseGuard starts when a copy reaches directional EOF.
// A separate timer leaves the adaptive buffer's TCP read probe independent.
type halfCloseGuard struct {
	idle        time.Duration
	onIdle      func()
	muxWriter   net.Conn // frame completions are observable for this destination
	muxProgress *network.MuxWriteProgress
	muxStreamID uint32

	active       atomic.Bool
	mu           sync.Mutex
	timer        *time.Timer
	lastProgress time.Time
	unwatch      func()
	stopped      bool
}

func (g *halfCloseGuard) arm(from net.Conn) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.timer == nil && !g.stopped {
		g.lastProgress = time.Now()
		g.active.Store(true)
		// If EOF came from smux, the remaining copy writes to it. Watch
		// that stream while a Write may be waiting for flow-control credit.
		if g.muxProgress != nil && from == g.muxWriter {
			g.unwatch = g.muxProgress.Watch(g.muxStreamID, g.progress)
		}
		g.timer = time.AfterFunc(g.idle, g.expire)
	}
}

func (g *halfCloseGuard) progress() {
	if g == nil || !g.active.Load() {
		return
	}
	g.mu.Lock()
	if !g.stopped {
		g.lastProgress = time.Now()
	}
	g.mu.Unlock()
}

func (g *halfCloseGuard) expire() {
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return
	}
	if remaining := g.idle - time.Since(g.lastProgress); remaining > 0 {
		g.timer.Reset(remaining)
		g.mu.Unlock()
		return
	}
	g.disarm()
	g.mu.Unlock()
	g.onIdle()
}

func (g *halfCloseGuard) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.disarm()
	if g.timer != nil {
		g.timer.Stop()
	}
}

// disarm runs under mu and releases the observer before a potentially slow
// stream close.
func (g *halfCloseGuard) disarm() {
	g.stopped = true
	g.active.Store(false)
	if g.unwatch != nil {
		g.unwatch()
		g.unwatch = nil
	}
}

func expireHalfClosedRelay(a, b net.Conn) {
	// Release the local TCP socket before smux's Close waits to send its FIN.
	if _, ok := relayConn(a).(*smux.Stream); ok {
		a, b = b, a
	}
	// A smux Write already queued in the session waits on its write deadline
	// or on the session. Expire the stream's deadline to wake that Write
	// without closing the shared session or affecting sibling streams.
	now := time.Now()
	_ = a.SetDeadline(now)
	_ = b.SetDeadline(now)
	_ = a.Close()
	_ = b.Close()
}
