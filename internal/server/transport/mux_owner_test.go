package transport

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

func TestDequeuedMuxSessionKeepsItsOwnerAcrossClientReplacement(t *testing.T) {
	for _, mode := range []string{"tcpmux", "wsmux", "kcp"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var seat clientSeat
			run := func(ctx context.Context, _ func()) { <-ctx.Done() }
			seat.sit(ctx, func() {}, func() {}, run)
			owner := seat.client()
			conn, peer := net.Pipe()
			defer peer.Close()
			session, err := smux.Client(conn, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			queue := make(chan pooledMuxSession, 1)
			if !seat.admitFor(ctx, owner, func(ctx context.Context) bool {
				return enqueueMuxSession(queue, ctx, session)
			}) {
				t.Fatal("live client's session was rejected")
			}
			pending := <-queue
			// The worker has dequeued the session, so draining the old pool
			// cannot find it, but it has not built the session loop yet.
			seat.sit(ctx, func() { drainTunnelConns(queue) }, func() {}, run)
			local := newMuxLocalQueue(1)
			user, userPeer := net.Pipe()
			defer user.Close()
			defer userPeer.Close()
			local.push(LocalTCPConn{conn: user, timeCreated: nowMillis(), remoteAddr: "127.0.0.1:80"}, nil)
			log := logrus.New()
			log.SetLevel(logrus.FatalLevel)
			var loop muxSession
			var sessions *int32
			switch mode {
			case "tcpmux":
				s := &TcpMuxTransport{lifecycle: lifecycle{logger: log}, config: &TcpMuxConfig{MuxCon: 1}}
				loop = s.session(&tcpMuxGen{ctx: ctx, localChannel: local}, pending.owner)
				sessions = &s.sessionCounter
			case "wsmux":
				s := &WsMuxTransport{lifecycle: lifecycle{logger: log}, config: &WsMuxConfig{MuxCon: 1}}
				loop = s.session(&wsMuxGen{ctx: ctx, localChannel: local}, pending.owner)
				sessions = &s.sessionCounter
			case "kcp":
				s := &KcpTransport{lifecycle: lifecycle{logger: log}, config: &KcpConfig{MuxCon: 1}}
				loop = s.session(&kcpGen{ctx: ctx, localChannel: local}, pending.owner)
				sessions = &s.sessionCounter
			}
			if loop.ctx != owner || loop.ctx.Err() == nil || seat.client().Err() != nil {
				t.Fatal("dequeued session was rebound to the replacement client")
			}
			atomic.StoreInt32(sessions, 1)
			done := make(chan struct{})
			go func() { loop.run(pending.Session); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("old session worker survived client replacement")
			}
			if local.entries.Len() != 1 || atomic.LoadInt32(sessions) != 0 {
				t.Fatal("retired session consumed a new user's connection or leaked its counter")
			}
			select {
			case <-session.CloseChan():
			default:
				t.Fatal("retired session's socket remained open")
			}
		})
	}
}

func TestQueuedMuxSessionClosesWhenItsOwnerEnds(t *testing.T) {
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	session, err := smux.Client(conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	queue := make(chan pooledMuxSession, 1)
	if !enqueueMuxSession(queue, owner, session) {
		t.Fatal("live owner rejected")
	}
	cancel()
	select {
	case <-session.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("queued session retained its socket after owner cancellation")
	}
}

func TestQueuedWSMuxOwnerCancellationRunsDiscardOnce(t *testing.T) {
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	session, err := smux.Client(conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	discard := make(chan struct{}, 2)
	queue := make(chan pooledMuxSession, 1)
	if !tryEnqueueMuxEntry(queue, pooledMuxSession{
		Session: session,
		owner:   owner,
		onDiscard: func() {
			discard <- struct{}{}
		},
	}) {
		t.Fatal("carrier was rejected while owner was active")
	}
	cancel()
	select {
	case <-discard:
	case <-time.After(time.Second):
		t.Fatal("canceled queued carrier did not run its discard hook")
	}
	(<-queue).Close()
	select {
	case <-discard:
		t.Fatal("draining the canceled entry repeated its discard hook")
	default:
	}
}

func TestQueuedMuxSessionRetiresAfterProtocolError(t *testing.T) {
	conn, peer := net.Pipe()
	defer peer.Close()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := smux.Client(conn, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	queue := make(chan pooledMuxSession, 1)
	if !enqueueMuxSession(queue, t.Context(), session) {
		t.Fatal("live session was not admitted")
	}
	// A syntactically complete smux header with an impossible version.
	peer.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := peer.Write([]byte{255, 0, 0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-session.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("the protocol error left an unusable session in the pool")
	}
}

func TestClaimedWSMuxOwnerCancellationLeavesRepairToRelay(t *testing.T) {
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	session, err := smux.Client(conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	discard := make(chan struct{}, 2)
	queue := make(chan pooledMuxSession, 1)
	if !tryEnqueueMuxEntry(queue, pooledMuxSession{
		Session: session,
		owner:   owner,
		onDiscard: func() {
			discard <- struct{}{}
		},
	}) {
		t.Fatal("carrier was rejected while owner was active")
	}
	entry := <-queue
	if !entry.claimForRelay() {
		t.Fatal("live queued carrier could not transfer to relay")
	}
	cancel()
	select {
	case <-session.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("claimed carrier was not closed on owner cancellation")
	}
	entry.Close()
	select {
	case <-discard:
		t.Fatal("owner cancellation ran the queued discard hook on a claimed carrier")
	default:
	}
}
