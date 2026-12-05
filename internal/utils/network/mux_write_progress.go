package network

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"
)

const smuxDataCommand = 2

const muxWriteStallDelay = 100 * time.Millisecond

var muxWriteEpoch = time.Now()

// MuxWriteProgress observes physical writes and data-frame completion on one session.
// Individual frames can reach the wire while Stream.Write is still waiting
// for more flow-control credit. Keepalives, FINs, and other streams must not
// extend a relay's idle window.
type MuxWriteProgress struct {
	streams    atomic.Pointer[sync.Map] // created only when a relay requests frame progress
	writeSince atomic.Int64             // monotonic start offset, or zero when no write is in flight
}

func (m *MuxWriteProgress) startWrite(now time.Time) {
	if m != nil {
		m.writeSince.Store(int64(now.Sub(muxWriteEpoch)) + 1)
	}
}

func (m *MuxWriteProgress) finishWrite() {
	if m != nil {
		m.writeSince.Store(0)
	}
}

// WriteStalled reports a physical write that has been in flight for at least 100 ms.
func (m *MuxWriteProgress) WriteStalled() bool {
	since := m.writeSince.Load()
	return since != 0 && time.Since(muxWriteEpoch)-time.Duration(since-1) >= muxWriteStallDelay
}

// Watch registers the relay for this stream until the returned function runs.
func (m *MuxWriteProgress) Watch(id uint32, progress func()) func() {
	streams := m.streams.Load()
	if streams == nil {
		streams = new(sync.Map)
		if !m.streams.CompareAndSwap(nil, streams) {
			streams = m.streams.Load()
		}
	}
	streams.Store(id, progress)
	return func() { streams.Delete(id) }
}

func (m *MuxWriteProgress) wrote(header []byte, n int) {
	if m == nil || n <= smuxHeaderSize || len(header) < smuxHeaderSize || header[1] != smuxDataCommand {
		return
	}
	streams := m.streams.Load()
	if streams == nil {
		return
	}
	if progress, ok := streams.Load(binary.LittleEndian.Uint32(header[4:8])); ok {
		progress.(func())()
	}
}
