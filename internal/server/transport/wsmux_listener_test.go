package transport

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

func TestWSSMuxTCPListenerReusesItsTargetFrame(t *testing.T) {
	t.Run("target only", func(t *testing.T) { testWSSMuxTCPListenerAnnouncements(t, false, 0, 1) })
	t.Run("target and PROXY header", func(t *testing.T) { testWSSMuxTCPListenerAnnouncements(t, true, 0, 1) })
	t.Run("small configured frame", func(t *testing.T) { testWSSMuxTCPListenerAnnouncements(t, true, 32, 2) })
}

func testWSSMuxTCPListenerAnnouncements(t *testing.T, proxy bool, frameSize, writesPerUser int) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := NewWSMuxServer(ctx, &WsMuxConfig{
		Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 4, ProxyProtocol: proxy, MaxFrameSize: frameSize,
	}, silentLogger())
	g := s.newGen(ctx)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		s.forwarder(g).accept(listener, drainTestTarget)
	}()
	defer func() { cancel(); listener.Close(); <-finished }()

	var users [2]net.Conn
	for i := range users {
		users[i], err = net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer users[i].Close()
	}
	eventually(t, time.Second, func() bool {
		g.localChannel.mu.Lock()
		defer g.localChannel.mu.Unlock()
		return g.localChannel.depth() == len(users)
	}, "listener did not admit both TCP connections")
	g.localChannel.mu.Lock()
	first := g.localChannel.entries.Front()
	firstFrame := first.Value.(LocalTCPConn).targetFrame
	secondFrame := first.Next().Value.(LocalTCPConn).targetFrame
	g.localChannel.mu.Unlock()
	if firstFrame == nil || firstFrame != secondFrame {
		t.Fatal("TCP connections did not share the listener's encoded target")
	}

	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()
	cfg := *s.smuxConfig
	cfg.KeepAliveDisabled = true
	wire := &muxAnnouncementTestWire{Conn: local}
	carrier, err := smux.Client(wire, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer carrier.Close()
	peer, err := smux.Server(remote, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_, outBefore := metrics.Traffic()
	s.startCarrier(g, pooledMuxSession{Session: carrier, owner: ctx})
	for _, user := range users {
		stream := acceptDrainTestUser(t, peer)
		if proxy {
			var header [28]byte
			if _, err := io.ReadFull(stream, header[:]); err != nil ||
				!bytes.HasPrefix(header[:], []byte("\r\n\r\n\x00\r\nQUIT\n")) ||
				binary.BigEndian.Uint16(header[24:]) != uint16(user.LocalAddr().(*net.TCPAddr).Port) ||
				binary.BigEndian.Uint16(header[26:]) != uint16(listener.Addr().(*net.TCPAddr).Port) {
				t.Fatalf("unexpected PROXY header %x, error %v", header, err)
			}
		}
		checkDrainTestRelay(t, user, stream)
		user.Close()
		stream.Close()
	}
	if got, want := wire.dataWrites.Load(), int32(len(users)*writesPerUser); got != want {
		t.Fatalf("%d TCP users sent %d smux data writes, want %d", len(users), got, want)
	}
	_, outAfter := metrics.Traffic()
	var want uint64
	if proxy {
		want = 28 * uint64(len(users))
	}
	if got := outAfter - outBefore; got != want {
		t.Fatalf("counted %d outbound metadata bytes, want %d", got, want)
	}
}

type muxAnnouncementTestWire struct {
	net.Conn
	dataWrites atomic.Int32
}

func (c *muxAnnouncementTestWire) Write(p []byte) (int, error) {
	if len(p) >= 8 && p[1] == 2 {
		c.dataWrites.Add(1)
	}
	return c.Conn.Write(p)
}

type failedMuxListener struct {
	net.Listener
	failed atomic.Bool
}

var errMuxAcceptFailure = errors.New("injected fatal mux listener failure")

func (l *failedMuxListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if l.failed.Load() && err != nil {
		return nil, errMuxAcceptFailure
	}
	return c, err
}

func listenerRecoveryServer(t *testing.T, mode config.TransportType, addr string, parent context.Context) *WsMuxTransport {
	t.Helper()
	return NewWSMuxServer(parent, &WsMuxConfig{
		BindAddr: addr, Token: "listener-recovery-token-0123456789", Mode: mode,
		ChannelSize: 8, MuxCon: 2, MuxVersion: 2, Nodelay: true,
		Heartbeat: time.Second, KeepAlive: time.Second,
		MaxFrameSize: 4096, MaxReceiveBuffer: 1 << 16, MaxStreamBuffer: 4096,
	}, quietLogger())
}

func TestWSMuxFatalListenerFailureReopensAnAuthenticatedTunnelPort(t *testing.T) {
	for _, mode := range []config.TransportType{config.WSMUX, config.WSSMUX} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			s := listenerRecoveryServer(t, mode, ln.Addr().String(), ctx)
			old := s.run.context()
			listener := &failedMuxListener{Listener: ln}
			httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })}
			if mode == config.WSSMUX {
				httpServer.TLSConfig, err = network.ServerTLSConfig(s.tlsSettings(), s.logger.Warnf)
				if err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan struct{})
			// Match tunnelListener's ownership: Restart must wait until the
			// failed HTTP loop has closed its sockets and released this slot.
			s.listeners.hold(context.Background())
			go func() {
				defer close(done)
				defer s.listeners.release()
				s.serveWebSocketListener(old, httpServer, listener, mode, &s.controlChannel, s.startAfterRestart)
			}()
			t.Cleanup(func() {
				cancel()
				httpServer.Close()
				s.run.stop()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("failed listener retained its supervisor")
				}
				s.Wait(context.Background())
			})
			// A permanent Accept error ends net/http's own temporary-error
			// retry. The tunnel must create a fresh generation automatically.
			listener.failed.Store(true)
			listener.Close()
			select {
			case <-old.Done():
			case <-time.After(3 * time.Second):
				t.Fatal("fatal listener error left the generation apparently live")
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				conn, err := network.WebSocketDialer(ctx, nil, s.config.BindAddr, "", "/channel", time.Second, time.Second, true,
					s.config.Token, mode, false, 1, 0, 0, 0)
				if err == nil {
					conn.Close()
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("replacement listener never authenticated a new control channel: %v", err)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if s.run.context() == old {
				t.Fatal("failure did not replace the old generation")
			}
		})
	}
}

func TestWSMuxDelayedListenerRecoveryCannotRestartANewerGeneration(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := listenerRecoveryServer(t, config.WSMUX, freeAddr(t), ctx)
	old := s.run.context()
	s.Restart()
	current := s.run.context()
	t.Cleanup(func() { cancel(); s.run.stop(); s.Wait(context.Background()) })
	s.restartGeneration(s.controlChannel.Close, s.startAfterRestart, old)
	if s.run.context() != current || current.Err() != nil {
		t.Fatal("a delayed failure from the old listener ended its replacement")
	}
}

func TestWSMuxListenerShutdownDoesNotStartAReplacementGeneration(t *testing.T) {
	for _, mode := range []config.TransportType{config.WSMUX, config.WSSMUX} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			s := listenerRecoveryServer(t, mode, ln.Addr().String(), ctx)
			old := s.run.context()
			httpServer := &http.Server{}
			if mode == config.WSSMUX {
				httpServer.TLSConfig, err = network.ServerTLSConfig(s.tlsSettings(), s.logger.Warnf)
				if err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				s.serveWebSocketListener(old, httpServer, ln, mode, &s.controlChannel, s.startAfterRestart)
			}()
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("intentional shutdown left the listener supervisor blocked")
			}
			if s.run.context() != old {
				t.Fatal("intentional shutdown created a replacement generation")
			}
		})
	}
}
