package network

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

func BenchmarkWSSMuxBinaryReceive(b *testing.B) {
	for _, readServer := range []bool{false, true} {
		for _, size := range []int{128, 16 << 10} {
			b.Run(fmt.Sprintf("server=%t/bytes=%d", readServer, size), func(b *testing.B) {
				server, client, _ := announcementPair(b, true, true)
				reader, writer := client, server
				if readServer {
					reader, writer = server, client
				}
				stream := WSMuxStream(reader)
				want := bytes.Repeat([]byte{0x5a}, size)
				got := make([]byte, size)
				parts := [][]byte{want}
				b.ReportAllocs()
				b.SetBytes(int64(size))
				done := make(chan struct{})
				go func() {
					defer close(done)
					for {
						if _, err := writer.WriteUncompressedBinaryBuffers(nil, parts); err != nil {
							reader.Close()
							return
						}
					}
				}()
				defer func() {
					reader.Close()
					writer.Close()
					<-done
				}()
				for b.Loop() {
					if _, err := io.ReadFull(stream, got); err != nil || !bytes.Equal(got, want) {
						b.Fatalf("read binary message: %v", err)
					}
				}
			})
		}
	}
}
