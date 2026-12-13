package network

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestHybridRecordReadAhead(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := &hybridRecordConn{Conn: a}
	if tcpMuxPressureConn(c) != a {
		t.Fatal("wrapped socket unavailable")
	}
	input := bytes.Repeat([]byte("abcd"), 32<<10)
	done := make(chan error, 1)
	go func() { _, err := b.Write(input); b.Close(); done <- err }()
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	got := make([]byte, len(input))
	if _, err := io.ReadFull(c, got[:3]); err != nil || c.records != nil {
		t.Fatal("small read", err)
	}
	if _, err := io.ReadFull(c, got[3:16384]); err != nil || c.records == nil || c.records.Buffered() == 0 {
		t.Fatal("no read ahead", err)
	}
	if _, err := io.ReadFull(c, got[16384:]); err != nil || !bytes.Equal(got, input) {
		t.Fatal("truncated read", err)
	}
	if _, err := c.Read(got); err != io.EOF {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
