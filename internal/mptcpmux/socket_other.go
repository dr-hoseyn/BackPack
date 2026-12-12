//go:build !linux

package mptcpmux

import (
	"errors"
	"net"
)

var errUnsupported = errors.New("mptcpmux requires Linux MPTCP socket diagnostics")

func CheckListener(net.Listener) error     { return errUnsupported }
func Inspect(*net.TCPConn) ([]Path, error) { return nil, errUnsupported }

func cpuSeconds() float64 { return 0 }
