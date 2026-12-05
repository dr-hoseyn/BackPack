package utils

import (
	"net"
	"testing"
)

type binaryStringSink struct{ net.Conn }

func (binaryStringSink) Write(p []byte) (int, error) { return len(p), nil }

func BenchmarkBinaryTargetAnnouncement(b *testing.B) {
	const target = "127.0.0.1:8081"
	c := &binaryStringSink{}
	b.Run("encode-each-time", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := SendBinaryString(c, target); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("reuse", func(b *testing.B) {
		frame, err := EncodeBinaryString(target)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := frame.Send(c); err != nil {
				b.Fatal(err)
			}
		}
	})
}
