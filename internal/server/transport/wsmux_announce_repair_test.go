package transport

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

// Pass the SYN to the peer and fail while announcing the destination.
type wssMuxBrokenAnnouncement struct {
	net.Conn
	writes atomic.Int32
}

func (c *wssMuxBrokenAnnouncement) Write(p []byte) (int, error) {
	if c.writes.Add(1) > 1 {
		return 0, io.ErrUnexpectedEOF
	}
	return c.Conn.Write(p)
}

func TestWSSMuxRepairsCarrierLostWhileAnnouncingQueuedUser(t *testing.T) {
	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", t.Context())
	g := server.newGen(server.run.context())
	server.countGeneration(g.ctx, &server.sessionCounter, 1)
	owner, cancel := context.WithCancel(g.ctx)
	defer cancel()
	worker := server.session(g, owner)
	requests := make(chan struct{}, 2)
	worker.reqNewConn = requests

	// Use a real watched smux session. In this fixture the client reads the
	// SYN but cannot receive a target because the underlying write fails.
	raw, peer := net.Pipe()
	defer peer.Close()
	wire := &wssMuxBrokenAnnouncement{Conn: raw}
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	go io.Copy(io.Discard, peer)

	local, user := net.Pipe()
	defer user.Close()
	defer local.Close()
	if !worker.limits.acquire() {
		t.Fatal("could not reserve a user slot")
	}
	// Reserve counts like the forwarder, without queuing a fresh growth
	// signal ahead of the carrier repair we want to observe.
	forward := portForwarder{muxQueue: g.localChannel, expireQueued: worker.dropLocal,
		queued: func() { worker.add(worker.streams, 1) },
	}
	const target = "127.0.0.1:8081"
	if !forward.offer(LocalTCPConn{conn: local, remoteAddr: target, timeCreated: nowMillis()}) {
		t.Fatal("could not queue user")
	}
	done := make(chan struct{})
	go func() { defer close(done); worker.run(session) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit after the carrier failure")
	}

	if wire.writes.Load() != 2 || owner.Err() != nil {
		t.Fatal("fixture did not reach the failed announcement with a live control owner")
	}
	if got := len(requests); got != 1 {
		t.Fatalf("carrier repair requests = %d, want 1 while the user is still waiting", got)
	}
	if sessions, users := atomic.LoadInt32(worker.sessions), atomic.LoadInt32(worker.streams); sessions != 0 || users != 1 {
		t.Fatalf("counts after repair request: %d carriers and %d users, want 0 and 1", sessions, users)
	}
	queued, ok := g.localChannel.pop()
	if !ok || queued.conn != local || queued.remoteAddr != target || !queued.pairing.claim() {
		t.Fatal("the failed carrier did not return the same live user to the queue")
	}
	worker.dropLocal(queued)
}

func TestWSSMuxChecksQueuedDemandAfterTheLostCarrierReleasesAdmission(t *testing.T) {
	for _, tt := range []struct {
		name      string
		drain     bool
		late      bool
		wantDials int
	}{
		{name: "user still waiting", wantDials: 1},
		{name: "user arrived while admission was held", late: true, wantDials: 1},
		{name: "sibling served user while admission was held", drain: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", t.Context())
				g := server.newGen(server.run.context())
				server.countGeneration(g.ctx, &server.sessionCounter, 1)
				worker := server.session(g, g.ctx)
				requests := make(chan struct{}, 2)
				worker.reqNewConn = requests
				worker.draining = func() bool { return true }

				raw, peer := net.Pipe()
				defer peer.Close()
				resume := make(chan struct{})
				finishClose := sync.OnceFunc(func() { close(resume) })
				defer finishClose()
				wire := &heldCarrierClose{Conn: raw, closing: make(chan struct{}), proceed: resume}
				released := make(chan struct{})
				worker.admissionReleased = released
				cfg := smux.DefaultConfig()
				cfg.KeepAliveDisabled = true
				session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
					close(released)
				})
				if err != nil {
					t.Fatal(err)
				}

				done := make(chan struct{})
				go func() { defer close(done); worker.run(session) }()
				synctest.Wait()
				queueUser := func() {
					if !g.localChannel.push(LocalTCPConn{timeCreated: nowMillis()}, nil) {
						t.Fatal("could not queue user")
					}
				}
				if !tt.late {
					queueUser()
				}
				go session.Close()
				<-wire.closing
				synctest.Wait()
				if got := len(requests); got != 0 {
					t.Fatalf("got %d repairs before admission was released", got)
				}

				if tt.late {
					queueUser()
				}
				if tt.drain {
					if _, ok := g.localChannel.pop(); !ok {
						t.Fatal("the queued user was unavailable to a sibling")
					}
				}
				finishClose()
				<-done
				if got := len(requests); got != tt.wantDials {
					t.Fatalf("got %d repairs after admission was released, want %d", got, tt.wantDials)
				}
			})
		})
	}
}
