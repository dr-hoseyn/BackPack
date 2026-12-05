package network

import (
	"fmt"
	"slices"

	"github.com/backpack/backpack/config"
	"github.com/xtaci/smux"
)

const (
	DefaultMuxFrameSize     = 32768
	DefaultMuxReceiveBuffer = 32 << 20
	DefaultMuxStreamBuffer  = 16 << 20

	wssMuxReceiveHeadroom   = 64 << 10  // room for one maximum-size inbound frame
	smuxInitialStreamWindow = 256 << 10 // smux v2 gives every new stream this much credit
)

// WSMuxSessionConfig sets up the same smux parameters for validation and for
// new data sessions. Zero-valued tuning uses the reverse engine's defaults.
func WSMuxSessionConfig(version int, settings MuxSettings, secure bool) *smux.Config {
	if settings.MaxFrameSize <= 0 {
		settings.MaxFrameSize = DefaultMuxFrameSize
	}
	if settings.MaxReceiveBuffer <= 0 {
		settings.MaxReceiveBuffer = DefaultMuxReceiveBuffer
	}
	if settings.MaxStreamBuffer <= 0 {
		settings.MaxStreamBuffer = DefaultMuxStreamBuffer
	}
	if secure && (version == MuxVersionAuto || version == 2) &&
		settings.MaxReceiveBuffer > smuxInitialStreamWindow && settings.MaxStreamBuffer <= settings.MaxReceiveBuffer {
		// Keep a paused consumer from exhausting the carrier's shared
		// receive buffer. Auto can negotiate v2 after this config is built.
		limit := max(smuxInitialStreamWindow, settings.MaxReceiveBuffer-wssMuxReceiveHeadroom)
		settings.MaxStreamBuffer = min(settings.MaxStreamBuffer, limit)
	}
	settings.MaxFrameSize = WSMuxFrameSize(settings.MaxFrameSize, secure)
	return SmuxConfig(ResolveStaticMuxVersion(version), settings)
}

// ValidateWSMuxSessionSettings checks every enabled reverse WebSocket mux
// carrier before it can establish a control channel with an unusable data pool.
func ValidateWSMuxSessionSettings(cfg *config.Config) error {
	s, c := cfg.Server, cfg.Client
	for _, side := range []struct {
		name, addr string
		primary    config.TransportType
		fallbacks  []config.TransportType
		version    int
		settings   MuxSettings
	}{
		{"server", s.BindAddr, s.Transport, s.FallbackTransports, s.MuxVersion,
			MuxSettings{s.MaxFrameSize, s.MaxReceiveBuffer, s.MaxStreamBuffer}},
		{"client", c.RemoteAddr, c.Transport, c.FallbackTransports, c.MuxVersion,
			MuxSettings{c.MaxFrameSize, c.MaxReceiveBuffer, c.MaxStreamBuffer}},
	} {
		if side.addr == "" {
			continue
		}
		for _, mode := range []config.TransportType{config.WSMUX, config.WSSMUX} {
			if mode != side.primary && !slices.Contains(side.fallbacks, mode) {
				continue
			}
			session := WSMuxSessionConfig(side.version, side.settings, mode == config.WSSMUX)
			if err := smux.VerifyConfig(session); err != nil {
				return fmt.Errorf("[%s] %s: %w", side.name, mode, err)
			}
		}
	}
	return nil
}
