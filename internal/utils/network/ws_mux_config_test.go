package network

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/xtaci/smux"
)

func TestWSSMuxKeepsReceiveCapacityForASecondStream(t *testing.T) {
	for _, tt := range []struct {
		name          string
		receiveBudget int
		remainder     int
	}{
		{name: "512 KiB buffer", receiveBudget: 512 << 10, remainder: 64 << 10},
		{name: "256 KiB buffer", receiveBudget: 256 << 10, remainder: 32 << 10},
		{name: "128 KiB buffer", receiveBudget: 128 << 10, remainder: 16 << 10},
	} {
		t.Run(tt.name, func(t *testing.T) {
			testWSSMuxSiblingReceiveCapacity(t, tt.receiveBudget, tt.remainder)
		})
	}
}

func testWSSMuxSiblingReceiveCapacity(t *testing.T, receiveBudget, remainder int) {
	t.Helper()
	cfg := WSMuxSessionConfig(2, MuxSettings{
		MaxFrameSize: 16 << 10, MaxReceiveBuffer: receiveBudget, MaxStreamBuffer: receiveBudget,
	}, true)
	cfg.KeepAliveDisabled = true
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	sender, err := smux.Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	receiver, err := smux.Server(right, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	bulk, err := sender.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	slowConsumer, err := receiver.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	// Reading once advertises the receiver's configured per-stream window.
	// Then pause this consumer while allowing the carrier reader to proceed.
	if _, err := bulk.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(slowConsumer, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := bulk.Write(make([]byte, receiveBudget-remainder)); err != nil {
		t.Fatal(err)
	}
	bulk.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	tailBytes, tailErr := bulk.Write(make([]byte, remainder))

	type openResult struct {
		stream *smux.Stream
		err    error
	}
	opened := make(chan openResult, 1)
	go func() {
		stream, err := sender.OpenStream()
		opened <- openResult{stream, err}
	}()
	var request *smux.Stream
	select {
	case result := <-opened:
		if result.err != nil {
			t.Fatal(result.err)
		}
		request = result.stream
	case <-time.After(time.Second):
		t.Fatal("the slow consumer filled the carrier and blocked a sibling stream")
	}
	sibling, err := receiver.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	request.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := request.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	sibling.SetReadDeadline(time.Now().Add(time.Second))
	var got [len("ping")]byte
	if _, err := io.ReadFull(sibling, got[:]); err != nil || string(got[:]) != "ping" {
		t.Fatalf("sibling received %q, error %v", got, err)
	}
	if tailBytes != 0 || !errors.Is(tailErr, smux.ErrTimeout) {
		t.Fatalf("slow stream got %d additional bytes past its window, error %v", tailBytes, tailErr)
	}
	slowConsumer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.CopyN(io.Discard, slowConsumer, int64(receiveBudget-remainder)); err != nil {
		t.Fatal(err)
	}
	bulk.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := bulk.Write([]byte("resume")); err != nil {
		t.Fatal(err)
	}
	var resumed [len("resume")]byte
	if _, err := io.ReadFull(slowConsumer, resumed[:]); err != nil || string(resumed[:]) != "resume" {
		t.Fatalf("resumed stream received %q, error %v", resumed, err)
	}
}

func TestWSSMuxReceiveHeadroomRespectsSessionSettings(t *testing.T) {
	const receive = 1 << 20
	for _, tt := range []struct {
		name    string
		version int
		secure  bool
		receive int
		stream  int
		want    int
	}{
		{name: "v2 leaves room", version: 2, secure: true, receive: receive, stream: receive, want: receive - 64<<10},
		{name: "automatic negotiation can use v2", secure: true, receive: receive, stream: receive, want: receive - 64<<10},
		{name: "v1 has no stream credit", version: 1, secure: true, receive: receive, stream: receive, want: receive},
		{name: "plain websocket", version: 2, receive: receive, stream: receive, want: receive},
		{name: "already has room", version: 2, secure: true, receive: receive, stream: receive / 2, want: receive / 2},
		{name: "advertised window below initial credit", version: 2, secure: true, receive: 288 << 10, stream: 288 << 10, want: 252 << 10},
		{name: "small configured window", version: 2, secure: true, receive: 128 << 10, stream: 128 << 10, want: 112 << 10},
		{name: "keep an existing small stream window", version: 2, secure: true, receive: 128 << 10, stream: 32 << 10, want: 32 << 10},
		{name: "minimum window remains valid", version: 2, secure: true, receive: 1, stream: 1, want: 1},
		{name: "smallest window with headroom", version: 2, secure: true, receive: 2, stream: 2, want: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := WSMuxSessionConfig(tt.version, MuxSettings{MaxReceiveBuffer: tt.receive, MaxStreamBuffer: tt.stream}, tt.secure)
			if cfg.MaxReceiveBuffer != tt.receive || cfg.MaxStreamBuffer != tt.want {
				t.Fatalf("session and stream windows = %d and %d, want %d and %d",
					cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer, tt.receive, tt.want)
			}
		})
	}
}

func TestWSMuxSessionSettingsValidateTheEffectiveFallbackConfig(t *testing.T) {
	cfg := config.Config{Client: config.ClientConfig{
		RemoteAddr:         "example.test:443",
		Transport:          config.TCP,
		FallbackTransports: []config.TransportType{config.WSSMUX},
	}}
	if err := ValidateWSMuxSessionSettings(&cfg); err != nil {
		t.Fatalf("omitted tuning did not use engine defaults: %v", err)
	}

	// WSSMux aligns this frame to the TLS record. The plain WebSocket
	// fallback must still reject the unadjusted value.
	cfg.Client.MaxFrameSize = 65536
	if err := ValidateWSMuxSessionSettings(&cfg); err != nil {
		t.Fatalf("rejected a valid aligned WSSMux frame: %v", err)
	}
	cfg.Client.FallbackTransports = append(cfg.Client.FallbackTransports, config.WSMUX)
	if err := ValidateWSMuxSessionSettings(&cfg); err == nil || !strings.Contains(err.Error(), "[client] wsmux: max frame size") {
		t.Fatalf("plain WSMux fallback validation returned %v", err)
	}

	cfg.Client.FallbackTransports = []config.TransportType{config.WSSMUX}
	cfg.Client.MaxReceiveBuffer = 1 << 20 // too small for the default stream window
	if err := ValidateWSMuxSessionSettings(&cfg); err == nil || !strings.Contains(err.Error(), "[client] wssmux: max stream buffer") {
		t.Fatalf("secure WSSMux fallback validation returned %v", err)
	}
	cfg.Client.RemoteAddr = ""
	if err := ValidateWSMuxSessionSettings(&cfg); err != nil {
		t.Fatalf("unused endpoint prevented startup: %v", err)
	}
}
