package handlers

import (
	"net"
	"sync"
	"time"

	"github.com/xtaci/smux"
)

const halfCloseWriteSize = 4 << 10

// halfCloseGuard starts only after directional EOF has been propagated.
// A separate timer leaves the adaptive buffer's TCP read probe independent.
type halfCloseGuard struct {
	idle      time.Duration
	onIdle    func()
	muxWriter net.Conn // frame completions are observable for this destination

	mu           sync.Mutex
	timer        *time.Timer
	lastProgress time.Time
	stopped      bool
}

func (g *halfCloseGuard) arm() {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.timer == nil && !g.stopped {
		g.lastProgress = time.Now()
		g.timer = time.AfterFunc(g.idle, g.expire)
	}
}

func (g *halfCloseGuard) progress() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.timer != nil && !g.stopped {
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
	g.stopped = true
	g.mu.Unlock()
	g.onIdle()
}

func (g *halfCloseGuard) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopped = true
	if g.timer != nil {
		g.timer.Stop()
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
