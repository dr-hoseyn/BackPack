package transport

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

type wssMuxBrokenOpen struct {
	*heldCarrierClose
}

func (*wssMuxBrokenOpen) Write([]byte) (int, error) {
	return 0, io.ErrUnexpectedEOF
}

func TestWSSMuxRequestsRepairAfterTheAdmissionSlotIsFree(t *testing.T) {
	t.Run("live control owner receives repair", func(t *testing.T) {
		testWSSMuxRepairAfterAdmission(t, false)
	})
	t.Run("replacement receives queued user demand", func(t *testing.T) {
		testWSSMuxRepairAfterAdmission(t, true)
	})
}

func testWSSMuxRepairAfterAdmission(t *testing.T, replaceOwner bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", ctx)
	server.config.MaxSessions = 1
	g := server.newGen(server.run.context())
	g.admissionSlots <- struct{}{}
	server.countGeneration(g.ctx, &server.sessionCounter, 1)

	released := make(chan struct{})
	raw, peer := net.Pipe()
	defer peer.Close()
	resume := make(chan struct{})
	finishClose := sync.OnceFunc(func() { close(resume) })
	defer finishClose()
	wire := &wssMuxBrokenOpen{&heldCarrierClose{
		Conn: raw, closing: make(chan struct{}), proceed: resume,
	}}
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true
	session, err := network.NewWatchedWSMuxSession(wire, nil, cfg, smux.Client, func() {
		<-g.admissionSlots
		close(released)
	})
	if err != nil {
		t.Fatal(err)
	}

	owner, cancelOwner := context.WithCancel(g.ctx)
	defer cancelOwner()
	worker := server.session(g, owner)
	requests := make(chan struct{}, 2)
	worker.reqNewConn = requests
	worker.admissionReleased = released
	local, user := net.Pipe()
	defer user.Close()
	defer local.Close()
	if !worker.limits.acquire() {
		t.Fatal("could not reserve a user slot")
	}
	forward := portForwarder{muxQueue: g.localChannel, expireQueued: worker.dropLocal,
		queued: func() { worker.add(worker.streams, 1) },
	}
	if !forward.offer(LocalTCPConn{conn: local, remoteAddr: "127.0.0.1:8081", timeCreated: nowMillis()}) {
		t.Fatal("could not queue user")
	}
	done := make(chan struct{})
	go func() { defer close(done); worker.run(session) }()
	select {
	case <-wire.closing:
	case <-ctx.Done():
		t.Fatal("the failed carrier did not start closing")
	}
	select {
	case <-requests:
		t.Fatal("replacement requested while the old carrier still holds admission")
	case <-time.After(100 * time.Millisecond):
	}
	var replacement net.Conn
	readDemand := func(peer net.Conn, wait time.Duration) bool {
		t.Helper()
		if err := peer.SetReadDeadline(time.Now().Add(wait)); err != nil {
			t.Fatal(err)
		}
		for {
			signal, err := utils.ReceiveBinaryByte(peer)
			if err != nil {
				return false
			}
			if signal == utils.SG_Chan {
				return true
			}
		}
	}
	if replaceOwner {
		cancelOwner()
		newOwner, stopReplacement := context.WithCancel(g.ctx)
		defer stopReplacement()
		peer, wire := net.Pipe()
		replacement = peer
		defer peer.Close()
		control := server.control(g, newOwner, func() {})
		control.link = controlwire.Net(wire)
		go control.run()
		if readDemand(peer, 20*time.Millisecond) {
			t.Fatal("replacement received demand before the physical slot was free")
		}
	}
	finishClose()
	if !replaceOwner {
		select {
		case <-requests:
			select {
			case <-released:
			default:
				t.Fatal("replacement requested before the admission slot was released")
			}
		case <-ctx.Done():
			t.Fatal("no repair was requested after the admission slot opened")
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("failed worker did not exit")
	}
	if len(requests) != 0 {
		t.Fatal("failed worker sent an extra repair")
	}
	select {
	case <-released:
	case <-ctx.Done():
		t.Fatal("the carrier never released its admission slot")
	}
	if replacement != nil && !readDemand(replacement, 500*time.Millisecond) {
		t.Fatal("replacement did not receive queued user demand")
	}
	if count := atomic.LoadInt32(&server.streamCounter); count != 1 {
		t.Fatalf("requeued user counted %d times, want one", count)
	}
	select {
	case g.admissionSlots <- struct{}{}:
		<-g.admissionSlots
	default:
		t.Fatal("replacement could not reserve the released admission slot")
	}
	queued, ok := g.localChannel.pop()
	if !ok || queued.conn != local || !queued.pairing.claim() {
		t.Fatal("carrier repair lost its queued user")
	}
	worker.dropLocal(queued)
}
