package network

import "github.com/xtaci/smux"

// SecureMuxConfig is for smux v2 running directly over TLS. Like WSSMux,
// leave space for the wire header so a full frame avoids a tiny TLS tail.
func SecureMuxConfig(settings MuxSettings) *smux.Config {
	settings.MaxFrameSize = tlsRecordAlignedSize(settings.MaxFrameSize, smuxHeaderSize)
	cfg := SmuxConfig(2, settings)
	cfg.ReadControlWhenFull = true
	cfg.AsyncWindowUpdates = true
	cfg.BatchWrites = true
	return cfg
}
