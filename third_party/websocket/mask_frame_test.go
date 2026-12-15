package websocket

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

func TestMaskBytesFrameBoundaries(t *testing.T) {
	key := [4]byte{0xd3, 0x7f, 0, 0x81}
	for _, size := range []int{0, 63, 64, 65, 127, 128, 129, 191, 192, 193, 16383, 16384, 32752, 32768, 65535, 65536, 65537} {
		original := make([]byte, size+64)
		for i := range original {
			original[i] = byte(i*29 + 17)
		}
		got, want := make([]byte, len(original)), make([]byte, len(original))
		for offset := 16; offset < 32; offset++ {
			for pos := 0; pos < 4; pos++ {
				copy(got, original)
				copy(want, original)
				next := maskBytes(key, pos, got[offset:offset+size])
				end := maskBytesByByte(key, pos, want[offset:offset+size])
				if next != end || !bytes.Equal(got, want) {
					t.Fatalf("size=%d offset=%d pos=%d next=%d want=%d", size, offset, pos, next, end)
				}
			}
		}
	}
}

func BenchmarkMaskFrame(b *testing.B) {
	for _, size := range []int{8, 64, 128, 512, 4096, 16384, 32752, 65536} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			key := [4]byte{0xd3, 0x7f, 0, 0x81}
			data := make([]byte, size+5)[5:]
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				maskBytes(key, i&3, data)
			}
		})
	}
}

// BenchmarkMaskedFrames exercises both ends of a client-to-server transfer
// in memory, without TLS, TCP or scheduling delays. Each iteration sends a
// bulk message and a short message with separate eight-byte mux headers.
func BenchmarkMaskedFrames(b *testing.B) {
	b.Run("mixed", func(b *testing.B) {
		var wire bytes.Buffer
		client := newConn(fakeNetConn{Writer: &wire}, false, 256, 64<<10, &sync.Pool{}, nil, nil)
		server := newConn(fakeNetConn{Reader: &wire}, true, 4096, 256, nil, nil, nil)
		messages := [][][]byte{{make([]byte, 8), make([]byte, 32752)}, {make([]byte, 8), make([]byte, 64)}}
		dst := make([]byte, 32752)
		b.SetBytes(32752 + 64 + 2*8)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, parts := range messages {
				if _, err := client.WriteUncompressedBinaryBuffers(nil, parts); err != nil {
					b.Fatal(err)
				}
				if kind, err := server.NextMessage(); err != nil || kind != BinaryMessage {
					b.Fatalf("message type %d: %v", kind, err)
				}
				for _, part := range parts {
					remaining := dst[:len(part)]
					for len(remaining) > 0 {
						n, err := server.ReadMessagePayload(remaining)
						if err != nil || n == 0 {
							b.Fatalf("read %d: %v", n, err)
						}
						remaining = remaining[n:]
					}
				}
			}
		}
	})
}
