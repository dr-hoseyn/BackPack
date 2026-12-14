package masqueh2

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestCancelledParentCannotStartH2Listener(t *testing.T) {
	cfg, _ := testTLS(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c, err := Listen(ctx, "127.0.0.1:0", "127.0.0.1:62101", "test-listener-owner", cfg)
	if c != nil {
		defer c.Close()
	}
	if c != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled startup returned a listener=%t, err=%v", c != nil, err)
	}
}

// Race cancellation with listener publication. Close must wait for the accept
// loop even when parent cancellation wins the first call to Close.
func TestH2ListenerCancellationDuringStartup(t *testing.T) {
	cfg, _ := testTLS(t)
	for range 32 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { cancel(); close(done) }()
		c, err := Listen(ctx, "127.0.0.1:0", "127.0.0.1:62101", "test-listener-owner", cfg)
		<-done
		if errors.Is(err, context.Canceled) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		addr := c.LocalAddr().String()
		c.Close()
		again, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("listener %s survived Close: %v", addr, err)
		}
		again.Close()
	}
}
