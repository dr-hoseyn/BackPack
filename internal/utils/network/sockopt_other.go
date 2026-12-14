//go:build !linux

package network

import (
	"net"
	"syscall"
)

func WSMuxLoopbackReceiver(*net.TCPConn) syscall.RawConn { return nil }
func RefreshWSMuxLoopbackWindow(syscall.RawConn)         {}

// setCongestion is a no-op off Linux: TCP_CONGESTION is a Linux socket option.
// Backpack runs on Linux servers; this keeps local builds on other systems
// compiling.
func setCongestion(fd uintptr, algo string) {}

func configureWSMuxLoopback(fd uintptr, address string) {}
