//go:build !linux

package transport

import "net"

func enableUDPReplyPaths(*net.UDPConn) ([]byte, error) { return nil, nil }
func parseUDPReplyPath([]byte, bool) udpReplyPath      { return udpReplyPath{} }
func (udpReplyPath) controlMessage() []byte            { return nil }
