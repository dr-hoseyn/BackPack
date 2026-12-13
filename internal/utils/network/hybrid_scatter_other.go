//go:build !linux

package network

import (
	"io"
	"net"
)

// Use the portable buffered reader on platforms without Linux readv.
type hybridScatter struct{ io.Reader }

func newHybridScatter(net.Conn) *hybridScatter { return nil }
