package transport

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/backpack/backpack/internal/utils/handlers"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"
)

func TestWSSMuxRelayTrackingScope(t *testing.T) {
	ctx := context.Background()
	cfg := smux.DefaultConfig()
	ws := &WsMuxTransport{config: &WsMuxConfig{Mode: config.WSSMUX}, smuxConfig: cfg}
	gen := &wsMuxGen{ctx: ctx}
	if !ws.session(gen, ctx).wssMux {
		t.Fatal("secure WebSocket session missing WSSMux tracking")
	}
	ws.config.Mode = config.WSMUX
	if ws.session(gen, ctx).wssMux {
		t.Fatal("plain WebSocket session enabled WSSMux tracking")
	}
	// A strict TCP mux session also has a frame size and carrier lifetime.
	tcp := &TcpMuxTransport{config: &TcpMuxConfig{Secure: struct{ mptcpmux.Transport }{}}, muxV2: cfg}
	if loop := tcp.session(&tcpMuxGen{ctx: ctx}, ctx); loop.relayFrame == 0 || loop.wssMux {
		t.Fatal("strict TCP mux must retain framing without WSSMux tracking")
	}
}

// Exercise both relay directions, including smux v2 credit starvation.
// A blocked write to the local user and one to smux are independent.
func TestWSSMuxStalledDuplexAdmission(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, local := range []bool{false, true} {
			if !local && version == 1 {
				continue
			} // v1 has no per-stream credit
			t.Run(fmt.Sprintf("v%d/local=%t", version, local), func(t *testing.T) {
				cfg := network.WSMuxSessionConfig(version, network.MuxSettings{MaxFrameSize: 8192, MaxStreamBuffer: 65536, MaxReceiveBuffer: 4 << 20}, true)
				cfg.KeepAliveDisabled = true
				l, r := net.Pipe()
				limit := time.Now().Add(20 * time.Second)
				if err := l.SetDeadline(limit); err != nil {
					t.Fatal(err)
				}
				if err := r.SetDeadline(limit); err != nil {
					t.Fatal(err)
				}
				defer l.Close()
				defer r.Close()
				sender, err := smux.Client(l, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer sender.Close()
				receiver, err := smux.Server(r, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer receiver.Close()
				pair := func() (*smux.Stream, *smux.Stream) {
					t.Helper()
					a, err := sender.OpenStream()
					if err != nil {
						t.Fatal(err)
					}
					b, err := receiver.AcceptStream()
					if err != nil {
						t.Fatal(err)
					}
					return a, b
				}
				stream, peer := pair()
				listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				app, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
				if err != nil {
					t.Fatal(err)
				}
				defer app.Close()
				sink, err := listener.AcceptTCP()
				if err != nil {
					t.Fatal(err)
				}
				defer sink.Close()
				if err := app.SetDeadline(limit); err != nil {
					t.Fatal(err)
				}
				if err := sink.SetDeadline(limit); err != nil {
					t.Fatal(err)
				}
				if err := sink.SetWriteBuffer(32768); err != nil {
					t.Fatal(err)
				}
				if err := app.SetReadBuffer(65536); err != nil {
					t.Fatal(err)
				}
				hot, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
				tracked := &wssMuxBulkStream{Conn: stream, active: &hot.bulkStreams}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				joined := make(chan struct{})
				go func() {
					defer close(joined)
					defer tracked.release()
					handlers.TCPConnectionHandler(ctx, false, tracked.localEndpoint(sink), tracked, silentLogger(), nil, 0, false, handlers.RelayReadFrames{From: 8192, MuxCarrierDone: sender.CloseChan()})
				}()
				var writers sync.WaitGroup
				defer func() {
					cancel()
					app.Close()
					peer.Close()
					<-joined
					writers.Wait()
				}()
				var source, dest net.Conn = app, peer
				if local {
					source, dest = peer, app
				}
				chunk := bytes.Repeat([]byte{0xa5}, 8192)
				send := func(count int) <-chan error {
					done := make(chan error, 1)
					writers.Go(func() {
						for range count {
							if n, err := source.Write(chunk); err != nil || n != len(chunk) {
								done <- fmt.Errorf("write %d: %v", n, err)
								return
							}
						}
						done <- nil
					})
					return done
				}
				const warm = wssMuxBulkStreamBytes / 8192
				writes := send(warm)
				buf := make([]byte, len(chunk))
				for range warm {
					if _, err := io.ReadFull(dest, buf); err != nil || !bytes.Equal(buf, chunk) {
						t.Fatal("warmup mismatch", err)
					}
				}
				if err := <-writes; err != nil {
					t.Fatal(err)
				}

				for until := time.Now().Add(200 * time.Millisecond); hot.bulkStreams.Load() == 0 && time.Now().Before(until); {
					time.Sleep(time.Millisecond)
				}
				if hot.bulkStreams.Load() != 1 {
					t.Fatal("bulk relay not counted")
				}
				pending := send(256)

				start := time.Now()
				for _, ms := range []int{1100, 1508, 2026, 2768} {
					time.Sleep(time.Duration(ms)*time.Millisecond - time.Since(start))

					if local && version == 2 && len(pending) > 0 {
						t.Fatal("writer returned before cancellation")
					}
					if got := chooseReadyCarrier([]*muxQueueWaiter{hot, quiet}, nil).waiter; got != quiet {
						t.Errorf("idle sibling bypassed at %d ms", ms)
					}
					if got := chooseReadyCarrier([]*muxQueueWaiter{hot}, nil).waiter; got != hot {
						t.Fatal("last resort was excluded")
					}
					// SYN, PSH, FIN and a reply on this very carrier must progress.
					a, b := pair()
					for _, ends := range [][2]*smux.Stream{{a, b}, {b, a}} {
						if _, err := ends[0].Write([]byte("ping")); err != nil {
							t.Fatal(err)
						}
						if _, err := io.ReadFull(ends[1], buf[:4]); err != nil || string(buf[:4]) != "ping" {
							t.Fatal("sibling blocked", err)
						}
					}
					a.Close()
					b.Close()
				}
				cancel()
				<-joined
				app.Close()
				peer.Close()
				<-pending

				if got := hot.bulkStreams.Load(); got != 0 {
					t.Fatalf("after cancellation bulk count = %d", got)
				}
			})
		}
	}
}
