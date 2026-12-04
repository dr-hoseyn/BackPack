package network

import (
	"strings"
	"testing"

	"github.com/backpack/backpack/config"
)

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
