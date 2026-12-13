package network

import (
	"encoding/binary"
	"sync"
)

const smuxDataCommand = 2

// MuxWriteProgress observes successful writes of data frames on one session.
// Individual frames can reach the wire while Stream.Write is still waiting
// for more flow-control credit. Keepalives, FINs, and other streams must not
// extend a relay's idle window.
type MuxWriteProgress struct {
	streams sync.Map // stream ID to progress callback
}

// Watch registers the relay for this stream until the returned function runs.
func (m *MuxWriteProgress) Watch(id uint32, progress func()) func() {
	m.streams.Store(id, progress)
	return func() { m.streams.Delete(id) }
}

func (m *MuxWriteProgress) wrote(header []byte, n int) {
	// Vector writes supply only the first header. Contiguous TLS batches
	// can contain data for multiple streams interleaved with control frames.
	for m != nil && n > smuxHeaderSize && len(header) >= smuxHeaderSize {
		size := smuxHeaderSize + int(binary.LittleEndian.Uint16(header[2:4]))
		if size > n {
			return
		}
		if header[1] == smuxDataCommand && size > smuxHeaderSize {
			if progress, ok := m.streams.Load(binary.LittleEndian.Uint32(header[4:8])); ok {
				progress.(func())()
			}
		}
		if size >= len(header) {
			return
		}
		header = header[size:]
		n -= size
	}
}
