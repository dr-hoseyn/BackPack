//go:build !linux || (!amd64 && !arm64)

package network

import "net"

func wrapWSMuxDataSocket(conn net.Conn) net.Conn { return conn }
