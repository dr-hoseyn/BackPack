package network

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

// Hold small frames on actual TLS carriers while the receive side is stalled.
// The baseline can run this fixture verbatim. It does not inspect smux queues.
func TestWSSMuxBufferedSmallFramesProfile(t *testing.T) {
	if os.Getenv("BP_WSSMUX_BUFFERED_SMALL_FRAMES") != "1" {
		t.Skip("set BP_WSSMUX_BUFFERED_SMALL_FRAMES=1")
	}
	const carriers, streamsPerCarrier, payloadBytes = 4, 8, 4096
	const streams = carriers * streamsPerCarrier
	type streamPair struct {
		writer, reader *smux.Stream
	}
	var pairs []streamPair
	config := WSMuxSessionConfig(2, MuxSettings{
		MaxReceiveBuffer: 8 << 20, MaxStreamBuffer: 1 << 20,
	}, true)
	config.KeepAliveDisabled = true
	deadline := time.Now().Add(time.Minute)
	for range carriers {
		server, client, _ := announcementPair(t, true, true)
		send, err := NewWatchedWSMuxSession(WSMuxAnnouncementStream(server), server.NetConn(), config, smux.Client, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { send.Close() })
		receive, err := NewWatchedWSMuxSession(WSMuxStream(client), client.NetConn(), config, smux.Server, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { receive.Close() })
		receive.SetDeadline(deadline)
		for range streamsPerCarrier {
			writer, err := send.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			writer.SetWriteDeadline(deadline)
			// Reverse admission writes a target immediately after opening.
			if _, err := writer.Write([]byte{0x42}); err != nil {
				t.Fatal(err)
			}
			reader, err := receive.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			reader.SetReadDeadline(deadline)
			var marker [1]byte
			if _, err := io.ReadFull(reader, marker[:]); err != nil || marker[0] != 0x42 {
				t.Fatalf("stream setup marker = %x: %v", marker, err)
			}
			pairs = append(pairs, streamPair{writer: writer, reader: reader})
		}
	}

	payload := make([]byte, payloadBytes)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	var before, held, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	started := time.Now()
	results := make(chan error, streams)
	for _, pair := range pairs {
		go func() {
			for i := range payload {
				if _, err := pair.writer.Write(payload[i : i+1]); err != nil {
					results <- fmt.Errorf("frame %d: %w", i, err)
					return
				}
			}
			results <- pair.writer.CloseWrite()
		}()
	}
	for range streams {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(started)

	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&held)
	var reply bytes.Buffer
	for i, pair := range pairs {
		reply.Reset()
		if _, err := pair.reader.WriteTo(&reply); err != nil || !bytes.Equal(reply.Bytes(), payload) {
			t.Fatalf("stream %d drained %d bytes: %v", i, reply.Len(), err)
		}
	}
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	t.Logf("BUFFERED_SMALL carriers=%d streams=%d frames=%d verified_bytes=%d held_heap_delta_bytes=%d drained_heap_delta_bytes=%d fill_seconds=%.3f allocations=%d allocated_bytes=%d goroutines=%d",
		carriers, streams, len(payload)*streams, len(payload)*streams, int64(held.HeapAlloc)-int64(before.HeapAlloc),
		int64(after.HeapAlloc)-int64(before.HeapAlloc), elapsed.Seconds(), held.Mallocs-before.Mallocs, held.TotalAlloc-before.TotalAlloc, runtime.NumGoroutine())
}
