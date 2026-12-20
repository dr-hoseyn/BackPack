package network

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// A consumer can stall even after it has progressed beyond its greeting.
// A stream limit equal to the session budget must still leave a sibling room.
func TestWSSMuxV2StalledStreamHeadroom(t *testing.T) {
	t.Setenv("BP_WSSMUX_FAST_LAN", "")
	t.Setenv("BP_WSSMUX_BATCH", "")
	const capacity = 1 << 20
	cfg := WSMuxSessionConfig(2, MuxSettings{MaxReceiveBuffer: capacity, MaxStreamBuffer: capacity}, true)
	p := auditCarrierWithConfig(t, "127.0.0.1:0", cfg)
	slow, fast := p.open(t), p.open(t)
	deadline := time.Now().Add(4 * time.Second)
	for _, s := range []auditStream{slow, fast} {
		auditCheck(t, s.a.SetDeadline(deadline))
		auditCheck(t, s.b.SetDeadline(deadline))
	}
	data := bytes.Repeat([]byte{0x6a}, capacity)
	auditCheck(t, auditSend(slow.a, data[:512]))
	var prefix [512]byte
	_, err := io.ReadFull(slow.b, prefix[:])
	auditCheck(t, err)
	done := make(chan error, 1)
	go func() { done <- auditSend(slow.a, data) }()
	for {
		used, _ := p.b.ReceiveBufferUsage()
		if used == capacity/2 {
			break
		}
		if used > capacity/2 || time.Now().After(deadline) {
			t.Fatalf("queued %d, want %d", used, capacity/2)
		}
		time.Sleep(time.Millisecond)
	}
	auditCheck(t, fast.echo(7))
	select {
	case err := <-done:
		t.Fatalf("slow writer escaped credit wait: %v", err)
	default:
	}
	auditCheck(t, slow.a.Close())
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("blocked write succeeded after cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("close did not release writer")
	}
	auditCheck(t, slow.b.Close())
	auditCheck(t, fast.echo(8))
	if used, _ := p.b.ReceiveBufferUsage(); used != 0 {
		t.Fatalf("leaked %d queued bytes", used)
	}
}
