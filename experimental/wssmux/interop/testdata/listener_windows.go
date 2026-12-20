//go:build windows

// Test-only adapter for the listener excluded by BackPack's !windows tag.
// Refuse any options requiring native Linux behavior.
package network

import (
	"context"
	"fmt"
	"net"
	"time"
)

func ListenWithBuffers(network, address string, rcv, snd, mss int, alive time.Duration, _ bool, multi ...bool) (net.Listener, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil || host != "127.0.0.1" || (network != "tcp" && network != "tcp4") || rcv != 0 || snd != 0 || mss != 0 || len(multi) > 0 && multi[0] {
		return nil, fmt.Errorf("non-fixture listen request")
	}
	cfg := net.ListenConfig{KeepAlive: alive}
	return cfg.Listen(context.Background(), network, address)
}
