//go:build !linux

package network

import (
	"net"
	"time"
)

func tcpMuxSocketPressure(net.Conn) (int, bool) { return 0, false }

func WSMuxSharedTelemetry(conn net.Conn) net.Conn { return conn }

func newTCPMuxPressureReader(net.Conn, func(time.Duration)) func() (int, bool) { return nil }

func sampleMuxTCP(net.Conn) MuxTCPSnapshot { return MuxTCPSnapshot{} }

func limitTCPMuxBacklog(net.Conn) func() { return nil }

func newWSMuxBacklogTuner(net.Conn) func(time.Time) { return nil }
