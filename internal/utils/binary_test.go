package utils

import (
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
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

type binaryStringSource struct {
	net.Conn
	reader bytes.Reader
	chunk  int
}

func (c *binaryStringSource) Read(p []byte) (int, error) {
	if c.chunk > 0 && len(p) > c.chunk {
		p = p[:c.chunk]
	}
	return c.reader.Read(p)
}

func BenchmarkReceiveBinaryTarget(b *testing.B) {
	const target = "127.0.0.1:8081"
	frame, err := EncodeBinaryString(target)
	if err != nil {
		b.Fatal(err)
	}
	source := &binaryStringSource{}
	b.ReportAllocs()
	for b.Loop() {
		source.reader.Reset(frame.data)
		if got, err := ReceiveBinaryString(source); err != nil || got != target {
			b.Fatalf("target = %q, error %v", got, err)
		}
	}
}

func TestReceiveBinaryStringKeepsFollowingBytesAndEarlierTargets(t *testing.T) {
	source := &binaryStringSource{chunk: 7}
	frame, err := EncodeBinaryString("previous-target")
	if err != nil {
		t.Fatal(err)
	}
	source.reader.Reset(frame.data)
	previous, err := ReceiveBinaryString(source)
	if err != nil || previous != "previous-target" {
		t.Fatalf("first target = %q, error %v", previous, err)
	}
	for _, size := range []int{0, 256, 257, 65535} {
		target := strings.Repeat("x", size)
		frame, err := EncodeBinaryString(target)
		if err != nil {
			t.Fatal(err)
		}
		const tail = "application data"
		source.reader.Reset(append(frame.data, tail...))
		got, err := ReceiveBinaryString(source)
		if err != nil || got != target {
			t.Fatalf("received %d/%d target bytes, error %v", len(got), size, err)
		}
		following, err := io.ReadAll(source)
		if err != nil || string(following) != tail {
			t.Fatalf("following bytes = %q, error %v", following, err)
		}
		if previous != "previous-target" {
			t.Fatalf("an earlier decoded target was overwritten: %q", previous)
		}
	}
}

func TestReceiveBinaryStringReportsATruncatedTarget(t *testing.T) {
	source := &binaryStringSource{}
	for _, input := range [][]byte{{0}, {0, 4, 'x'}} {
		source.reader.Reset(input)
		if got, err := ReceiveBinaryString(source); got != "" || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated target = %q, error %v", got, err)
		}
	}
}

type binaryStringHeaderOnly struct {
	net.Conn
	capacity int
}

func (c *binaryStringHeaderOnly) Read(p []byte) (int, error) {
	c.capacity = cap(p)
	return 0, io.EOF
}

func TestReceiveBinaryStringWaitsForLengthWithOnlyAHeaderBuffer(t *testing.T) {
	conn := &binaryStringHeaderOnly{}
	if _, err := ReceiveBinaryString(conn); !errors.Is(err, io.EOF) {
		t.Fatalf("read without a target length: %v", err)
	}
	if conn.capacity != 2 {
		t.Fatalf("waiting for a two-byte target length held a %d-byte read buffer", conn.capacity)
	}
}
