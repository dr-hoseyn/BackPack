package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

func TestWSSMuxBackendTuningScope(t *testing.T) {
	ws := &WsMuxTransport{config: &WsMuxConfig{Mode: config.WSSMUX}, smuxConfig: smux.DefaultConfig()}
	if !ws.backend().wssMux {
		t.Fatal("secure WebSocket backend missing loopback tuning")
	}
	ws.config.Mode = config.WSMUX
	tcp := &TcpMuxTransport{config: &TcpMuxConfig{}}
	if ws.backend().wssMux || tcp.backend().wssMux {
		t.Fatal("non-WSSMux backend enabled WSSMux loopback tuning")
	}
}

// echoService is the local service a user asked for: it echoes what it reads.
func echoService(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); c.Close() }()
		}
	}()
	return ln.Addr().String()
}

func TestWSSMuxBackendDialsDropRepeatedRefusals(t *testing.T) {
	up := echoService(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	down := listener.Addr().String()
	listener.Close()

	target := down + backendSep + up
	group := backends.group([]string{down, up})
	group.mu.Lock()
	// Only live dials can change health during this test.
	group.lastCheck = time.Now().Add(time.Hour)
	group.mu.Unlock()
	client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX, DialTimeOut: 4 * time.Second}, silentLogger())
	defer client.state.Stop()

	for i := 0; i < 2*backendMaxFailed+1; i++ {
		conn := client.dialBackend(target, client.backend())
		if conn == nil {
			t.Fatalf("dial %d did not reach the healthy backend", i)
		}
		addr := conn.RemoteAddr().String()
		conn.Close()
		if addr != up {
			t.Fatalf("dial %d reached %s, want %s", i, addr, up)
		}
	}

	group.mu.Lock()
	dropped := !group.healthy[0] && group.healthy[1]
	group.mu.Unlock()
	if !dropped {
		t.Fatal("live connection refusals did not remove the failed backend from healthy rotation")
	}
}

// A mux session as the client serves it: the server side opens streams and
// names a target on each, the client relays each to its backend.
func TestEachStreamOnASessionReachesTheBackendItNames(t *testing.T) {
	target := echoService(t)
	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()

	var l lifecycle
	l.firstGeneration(context.Background(), silentLogger(), usageSpec{})

	clientSession, err := smux.Server(clientEnd, smux.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	go l.serveSession(clientSession, clientEnd.RemoteAddr(), backendOpts{dialTimeout: time.Second, keepAlive: time.Second})

	serverSession, err := smux.Client(serverEnd, smux.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}

	// A stream that never names its target must not hold up the ones behind
	// it: the target is read in the stream's own goroutine.
	silent, err := serverSession.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()

	for i := 0; i < 3; i++ {
		s, err := serverSession.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		streamTarget := target
		if i == 0 {
			// The first backend has no listener. This same stream must
			// reach the second backend without a reconnect by the peer.
			streamTarget = "127.0.0.1:0|" + target
		}
		if err := utils.SendBinaryString(s, streamTarget); err != nil {
			t.Fatal(err)
		}
		msg := []byte("hello")
		if _, err := s.Write(msg); err != nil {
			t.Fatal(err)
		}
		_ = s.SetReadDeadline(time.Now().Add(3 * time.Second))
		got := make([]byte, len(msg))
		if _, err := io.ReadFull(s, got); err != nil {
			t.Fatalf("stream %d: nothing came back from the backend: %v", i, err)
		}
		if string(got) != "hello" {
			t.Fatalf("stream %d: got %q", i, got)
		}
		s.Close()
	}
}

// A backend that refuses is the user's connection closed, not a hang.
func TestARefusedBackendClosesTheUsersConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	ln.Close()

	var l lifecycle
	l.firstGeneration(context.Background(), silentLogger(), usageSpec{})
	user, tunnel := net.Pipe()
	done := make(chan struct{})
	go func() { l.relayStream(tunnel, dead, backendOpts{dialTimeout: time.Second}); close(done) }()

	_ = user.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := user.Read(make([]byte, 1)); err == nil {
		t.Fatal("the user's connection stayed open with nothing behind it")
	}
	<-done
}

// A test that replaces net.DefaultResolver cannot share a process with
// transport workers from other tests that may still be dialing.
func isolateDefaultResolver(t *testing.T) bool {
	t.Helper()
	const env = "BACKPACK_ISOLATED_RESOLVER_TEST"
	if os.Getenv(env) == t.Name() {
		return true
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+t.Name()+"$", "-test.timeout=8s")
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("isolated DNS regression: %v\n%s", err, out)
	}
	return false
}

// Raw UDP uses the same DNS budget for its tunnel endpoint and local backend.
func TestRawUDPBackendAndEndpointDNSRespectCancellationAndTimeout(t *testing.T) {
	if !isolateDefaultResolver(t) {
		return
	}
	for _, backendPhase := range []bool{false, true} {
		for _, cancelGeneration := range []bool{true, false} {
			name := "endpoint"
			if backendPhase {
				name = "backend"
			}
			if cancelGeneration {
				name += "/cancel"
			} else {
				name += "/timeout"
			}
			t.Run(name, func(t *testing.T) {
				previous := net.DefaultResolver
				release := make(chan struct{})
				started := make(chan struct{}, 1)
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
					select {
					case started <- struct{}{}:
					default:
					}
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return nil, errors.New("resolver released")
					}
				}}
				ctx, cancel := context.WithCancel(context.Background())
				timeout := 40 * time.Millisecond
				if cancelGeneration {
					timeout = 5 * time.Second
				}
				config := &UdpConfig{RemoteAddr: "raw-endpoint.invalid:53", Endpoints: network.NewEndpoints("raw-endpoint.invalid:53"), DialTimeOut: timeout, ConnPoolSize: 1}
				c := &UdpTransport{config: config}
				c.logger = silentLogger()
				c.state.Reset(ctx, cancel, nil)
				run := c.tunnelDialer
				if backendPhase {
					listener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
					if err != nil {
						t.Fatal(err)
					}
					defer listener.Close()
					tunnel, err := net.DialUDP("udp", nil, listener.LocalAddr().(*net.UDPAddr))
					if err != nil {
						t.Fatal(err)
					}
					defer tunnel.Close()
					run = func() { c.localDialer("raw-backend.invalid:53", 53, tunnel) }
				}
				done := make(chan struct{})
				go func() { defer close(done); run() }()
				defer func() {
					cancel()
					unblock()
					select {
					case <-done:
					case <-time.After(time.Second):
						t.Error("raw UDP DNS worker did not stop")
					}
					net.DefaultResolver = previous
				}()
				select {
				case <-started:
				case <-time.After(time.Second):
					t.Fatal("raw UDP DNS did not start")
				}
				if cancelGeneration {
					cancel()
				}
				select {
				case <-done:
				case <-time.After(300 * time.Millisecond):
					t.Fatal("raw UDP DNS ignored cancellation or dial timeout")
				}
			})
		}
	}
}

// DNS is part of the UDP backend dial budget, and cancellation must not leave
// an old generation waiting for a resolver before it can reconnect.
func TestUDPBackendDNSObeysGenerationAndDialTimeout(t *testing.T) {
	if !isolateDefaultResolver(t) {
		return
	}
	for _, cancelGeneration := range []bool{true, false} {
		name := "timeout"
		if cancelGeneration {
			name = "generation"
		}
		t.Run(name, func(t *testing.T) {
			previous := net.DefaultResolver
			started := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-release:
					return nil, errors.New("resolver released")
				}
			}}
			ctx, cancel := context.WithCancel(context.Background())
			var l lifecycle
			l.firstGeneration(ctx, silentLogger(), usageSpec{})
			user, stream := net.Pipe()
			done := make(chan struct{})
			timeout := 40 * time.Millisecond
			if cancelGeneration {
				timeout = 5 * time.Second
			}
			go func() {
				defer close(done)
				l.relayStream(stream, "udp://stalled.backend.invalid:53", backendOpts{dialTimeout: timeout})
			}()
			defer func() {
				cancel()
				unblock()
				stream.Close()
				user.Close()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("UDP worker did not stop")
				}
				net.DefaultResolver = previous
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("DNS lookup did not start")
			}
			if cancelGeneration {
				cancel()
			}
			select {
			case <-done:
			case <-time.After(300 * time.Millisecond):
				t.Fatal("UDP backend DNS ignored generation cancellation or dial timeout")
			}
			user.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := user.Read(make([]byte, 1)); err == nil {
				t.Fatal("failed UDP dial left tunnel open")
			}
		})
	}
}

// A generation ending must also join an already connected, idle UDP flow.
func TestUDPBackendIdleFlowEndsWithGeneration(t *testing.T) {
	backend, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var l lifecycle
	l.firstGeneration(ctx, silentLogger(), usageSpec{})
	user, stream := net.Pipe()
	defer user.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.relayStream(stream, "udp://"+backend.LocalAddr().String(), backendOpts{dialTimeout: time.Second})
	}()
	defer func() {
		cancel()
		stream.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("idle UDP flow did not stop")
		}
	}()
	user.SetDeadline(time.Now().Add(time.Second))
	beforeIn, beforeOut := metrics.Traffic()
	payload := []byte("connected before cancellation")
	if err := network.WriteDatagram(user, payload); err != nil {
		t.Fatal(err)
	}
	backend.SetReadDeadline(time.Now().Add(time.Second))
	received := make([]byte, network.MaxDatagram)
	n, from, err := backend.ReadFromUDP(received)
	if err != nil || !bytes.Equal(received[:n], payload) {
		t.Fatalf("UDP backend payload=%q err=%v", received[:n], err)
	}
	reply := []byte("backend reply")
	if _, err := backend.WriteToUDP(reply, from); err != nil {
		t.Fatal(err)
	}
	n, err = network.ReadDatagram(user, received)
	if err != nil || !bytes.Equal(received[:n], reply) {
		t.Fatalf("UDP tunnel reply=%q err=%v", received[:n], err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("idle UDP flow outlived its generation")
	}
	afterIn, afterOut := metrics.Traffic()
	if in, out := afterIn-beforeIn, afterOut-beforeOut; in != uint64(2+len(payload)) || out != uint64(2+len(reply)) {
		t.Errorf("forwarded UDP counted %d bytes in and %d out, want %d in and %d out", in, out, 2+len(payload), 2+len(reply))
	}
	if _, err := user.Read(make([]byte, 1)); err == nil {
		t.Fatal("canceled UDP flow left tunnel open")
	}
}

type udpRelayFINWire struct {
	net.Conn
	hold    atomic.Bool
	started func()
	resume  <-chan struct{}
}

func (c *udpRelayFINWire) Write(p []byte) (int, error) {
	if c.hold.Load() {
		c.started()
		<-c.resume
	}
	return c.Conn.Write(p)
}

func TestWSMuxUDPClosesBackendWhileFINIsBlocked(t *testing.T) {
	backend, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	destination := backend.LocalAddr().(*net.UDPAddr)
	conn, err := net.DialUDP("udp4", nil, destination)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	a, b := net.Pipe()
	finStarted, resume := make(chan struct{}), make(chan struct{})
	releaseFIN := sync.OnceFunc(func() { close(resume) })
	wire := &udpRelayFINWire{Conn: a, started: sync.OnceFunc(func() { close(finStarted) }), resume: resume}
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	local, err := smux.Server(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	remote, err := smux.Client(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	defer releaseFIN()
	out, err := remote.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	in, err := local.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		relayUDPBackend(ctx, in, conn, silentLogger(), nil, 0, false)
	}()
	defer func() {
		releaseFIN()
		cancel()
		<-done
	}()
	_ = out.SetWriteDeadline(time.Now().Add(time.Second))
	if err := network.WriteDatagram(out, []byte("request")); err != nil {
		t.Fatal(err)
	}
	_ = backend.SetReadDeadline(time.Now().Add(time.Second))
	var packet [32]byte
	n, _, err := backend.ReadFromUDP(packet[:])
	if err != nil || string(packet[:n]) != "request" {
		t.Fatalf("backend request = %q, %v", packet[:n], err)
	}

	wire.hold.Store(true)
	if err := out.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finStarted:
	case <-time.After(time.Second):
		t.Fatal("the relay did not try to send its FIN")
	}
	if _, err := conn.Write([]byte("probe")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("UDP backend socket stayed open while the stream sent its FIN: %v", err)
	}

	releaseFIN()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the UDP relay did not stop after sending its FIN")
	}
	if local.IsClosed() {
		t.Fatal("closing the UDP relay closed the shared carrier")
	}
}

// A session belongs to its generation: when the generation ends, the session
// is closed and its loop returns. Over KCP nothing else would end it — the
// churn test found thirty-two of them left behind by eight clients.
func TestASessionEndsWithItsGeneration(t *testing.T) {
	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()

	parent, end := context.WithCancel(context.Background())
	var l lifecycle
	l.firstGeneration(parent, silentLogger(), usageSpec{})

	session, err := smux.Server(clientEnd, smux.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := smux.Client(serverEnd, smux.DefaultConfig()); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { l.serveSession(session, clientEnd.RemoteAddr(), backendOpts{}); close(done) }()

	end()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the session outlived its generation")
	}
	if !session.IsClosed() {
		t.Fatal("the loop returned but the session is still open")
	}
}

// UDP uses stream framing on every reverse transport. Growing the receive
// buffer must preserve empty packets, split frames and large UDP payloads.
type datagramHeaderReads struct {
	net.Conn
	capacities chan int
}

func (c datagramHeaderReads) Read(p []byte) (int, error) {
	if len(p) == 2 {
		select {
		case c.capacities <- cap(p):
		default:
		}
	}
	return c.Conn.Read(p)
}

func TestUDPBackendReceivesEveryFramedDatagram(t *testing.T) {
	listener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	backend, err := net.DialUDP("udp", nil, listener.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	user, stream := net.Pipe()
	defer user.Close()
	defer stream.Close()
	headers := make(chan int, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tunnelToBackend(datagramHeaderReads{Conn: stream, capacities: headers}, backend,
			silentLogger(), time.Now(), new(atomic.Int64))
	}()
	t.Cleanup(func() {
		stream.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("UDP receive worker did not stop")
		}
	})
	received := make([]byte, network.MaxDatagram)
	for _, size := range []int{0, 1, 1200, 16385, 64000, 7, 0, 1200} {
		select {
		case capacity := <-headers:
			if capacity > 2048 {
				t.Fatalf("the next UDP header read still holds a %d-byte buffer", capacity)
			}
		case <-time.After(time.Second):
			t.Fatal("the relay did not start reading the next UDP datagram")
		}
		payload := bytes.Repeat([]byte{byte(size)}, size)
		var frame bytes.Buffer
		if err := network.WriteDatagram(&frame, payload); err != nil {
			t.Fatal(err)
		}
		// A length prefix can span reads, and frames need not line up with reads.
		wire := frame.Bytes()
		for _, part := range [][]byte{wire[:1], wire[1:2], wire[2:]} {
			if len(part) > 0 {
				if _, err := user.Write(part); err != nil {
					t.Fatal(err)
				}
			}
		}
		listener.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := listener.ReadFromUDP(received)
		if err != nil || !bytes.Equal(received[:n], payload) {
			t.Fatalf("payload size%d received%d err%v", size, n, err)
		}
	}
	user.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("EOF did not end UDP receive worker")
	}
}
