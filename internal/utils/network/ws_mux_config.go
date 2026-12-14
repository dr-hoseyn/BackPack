package network

import (
	"fmt"
	"net"
	"os"
	"slices"
	"sync/atomic"

	"github.com/backpack/backpack/config"
	"github.com/xtaci/smux"
)

const (
	DefaultMuxFrameSize     = 32768
	DefaultMuxReceiveBuffer = 32 << 20
	DefaultMuxStreamBuffer  = 16 << 20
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
	settings.MaxFrameSize = WSMuxFrameSize(settings.MaxFrameSize, secure)
	session := SmuxConfig(ResolveStaticMuxVersion(version), settings)
	session.ReadControlWhenFull = secure
	session.PackSmallReceiveFrames = secure
	session.AsyncWindowUpdates = secure
	return session
}

// hybridCongestion chooses the hint before connect, per data socket.
// Control channels, non-Hybrid dials and listeners retain the global hint.
func hybridCongestion(hybrid bool) string {
	if hybrid {
		if os.Getenv("BP_HYBRID_AUTO") == "1" {
			// Keep the existing auto policy independent of manual tuning.
			// Change only new strict data dials, before MPTCP negotiation.
			if os.Getenv("BP_HYBRID_AUTO_CC") == "bbr" {
				return "bbr"
			}
			return "cubic"
		}
		switch cc := os.Getenv("BP_HYBRID_CC"); cc {
		case "cubic", "bbr":
			return cc
		}
	}
	return TCPCongestion
}

// hybridClientRecords wraps a verified strict data dial. The listener,
// control channel and ordinary WSSMux never arm the delayed hint.
func hybridClientRecords(c net.Conn) *hybridRecordConn {
	return &hybridRecordConn{Conn: c, bulkBBR: os.Getenv("BP_HYBRID_AUTO") == "1" && os.Getenv("BP_HYBRID_AUTO_CC") == "bulk-bbr"}
}

// EnableHybridBatching only changes a negotiated per-carrier config.
// Raw legacy peers and v1 retain the original sender.
func EnableHybridBatching(cfg *smux.Config, wire net.Conn) {
	stream, framed := wire.(*webSocketStream)
	cfg.BatchWrites = cfg.Version == 2 && framed && stream != nil
	cfg.PreferShortWrites = cfg.BatchWrites && os.Getenv("BP_HYBRID_SHORT_WRITES") == "1"
	cfg.GrowReceiveWindow = cfg.BatchWrites && os.Getenv("BP_HYBRID_GROW_WINDOW") == "1"
	cfg.CompactWrites = cfg.BatchWrites && os.Getenv("BP_HYBRID_COMPACT") == "1"
	cfg.DirectBatch = cfg.BatchWrites && os.Getenv("BP_HYBRID_DIRECT") == "1"
	// The responding WebSocket client must mask its outgoing frames.
	// It can do so in private smux storage without a second payload copy.
	own := os.Getenv("BP_HYBRID_OWN_MEDIUM")
	cfg.OwnMediumWrites = cfg.BatchWrites && (own == "1" || (own == "responder" && !stream.announceOpen))
	// Both the announcement and admission streams open reverse streams.
	// With "responder", send the request immediately and allow only the
	// accepting peer to yield once to other ready response writers.
	policy := os.Getenv("BP_HYBRID_YIELD")
	cfg.YieldForBatch = cfg.BatchWrites && (policy == "1" || (policy == "responder" && !stream.announceOpen))
	cfg.DelayedWrites = nil
	if cfg.BatchWrites && os.Getenv("BP_HYBRID_AUTO") == "1" {
		cfg.DelayedWrites = new(atomic.Bool)
		cfg.DirectBatch = false
		cfg.OwnMediumWrites = false
		cfg.YieldForBatch = !stream.announceOpen
	}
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
		for _, mode := range []config.TransportType{config.WSMUX, config.WSSMUX, config.WSSMUXMPTCP} {
			if mode != side.primary && !slices.Contains(side.fallbacks, mode) {
				continue
			}
			session := WSMuxSessionConfig(side.version, side.settings, mode != config.WSMUX)
			if err := smux.VerifyConfig(session); err != nil {
				return fmt.Errorf("[%s] %s: %w", side.name, mode, err)
			}
		}
	}
	return nil
}
