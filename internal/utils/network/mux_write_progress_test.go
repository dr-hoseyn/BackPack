package network

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
)

func TestMuxWriteProgressInstallsConcurrentRelayWatchers(t *testing.T) {
	var progress MuxWriteProgress
	var connected sync.WaitGroup
	var updates atomic.Int32
	var unwatch [8]func()
	for i := range unwatch {
		connected.Go(func() {
			unwatch[i] = progress.Watch(uint32(i+1), func() { updates.Add(1) })
		})
	}
	connected.Wait()
	header := [smuxHeaderSize]byte{2, smuxDataCommand, 1}
	for i, stop := range unwatch {
		binary.LittleEndian.PutUint32(header[4:], uint32(i+1))
		progress.wrote(header[:], smuxHeaderSize+1)
		stop()
		progress.wrote(header[:], smuxHeaderSize+1)
	}
	if got := updates.Load(); got != int32(len(unwatch)) {
		t.Fatalf("got %d updates for %d watchers", got, len(unwatch))
	}
}

func BenchmarkMuxWriteProgressWithoutRelayWatchers(b *testing.B) {
	var progress MuxWriteProgress
	header := [smuxHeaderSize]byte{2, smuxDataCommand, 0, 64, 3}
	b.ReportAllocs()
	for b.Loop() {
		progress.wrote(header[:], smuxHeaderSize+(16<<10))
	}
}
