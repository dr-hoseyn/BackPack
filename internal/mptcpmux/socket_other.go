//go:build !linux

package mptcpmux

import (
	"errors"
	"net"
)

var errUnsupported = errors.New("mptcpmux requires Linux MPTCP socket diagnostics")

func CheckListener(net.Listener) error     { return errUnsupported }
func Inspect(*net.TCPConn) ([]Path, error) { return nil, errUnsupported }

func InspectInto(*net.TCPConn, []Path) ([]Path, error) { return nil, errUnsupported }
func joinErrors() map[string]uint64                    { return nil }
func configureCC(*net.TCPConn, string) (string, error) { return "", errUnsupported }
func cpuSeconds() float64                              { return 0 }
