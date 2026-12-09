package e2e

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
)

func TestWSSMuxV1FreshAdmissionWithBlockedCarrier(t *testing.T) {
	const bulkMarker byte = 0x7f
	const bulkSize = 64 << 20
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	var sent atomic.Int64
	go func() {
		for {
			conn, err := backend.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				var marker [1]byte
				if _, err := io.ReadFull(conn, marker[:]); err != nil {
					return
				}
				if marker[0] != bulkMarker {
					if _, err := conn.Write(marker[:]); err == nil {
						_, _ = io.Copy(conn, conn)
					}
					return
				}
				block := make([]byte, 64<<10)
				for range bulkSize / len(block) {
					n, err := conn.Write(block)
					sent.Add(int64(n))
					if err != nil {
						return
					}
				}
			}()
		}
	}()

	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "wssmux-v1-admission-pressure-test-token"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backend.Addr().String(), token)
	client := baseClientConfig("wssmux", server.BindAddr, token, nil)
	configureBoundedWSMux(server, client)
	server.MuxVersion, client.MuxVersion = 0, 0 // Automatic negotiation selects v1.
	server.MaxReceiveBuffer, client.MaxReceiveBuffer = 512<<10, 512<<10
	server.MaxStreamBuffer, client.MaxStreamBuffer = 256<<10, 256<<10
	client.ConnectionPool, client.WSMuxMaxSessions = 2, 2
	tun := runPair(t, server, client, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	collector := &metrics.Collector{}
	waitWSSMuxRecoveryCondition(t, 12*time.Second, "two live data carriers", func() bool {
		admission := collector.Snapshot().WSMuxAdmission
		return admission != nil && admission.Carriers == 2
	})

	slow, err := net.DialTimeout("tcp", tun.Entry, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if err := slow.(*net.TCPConn).SetReadBuffer(4 << 10); err != nil {
		t.Fatal(err)
	}
	if err := slow.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := slow.Write([]byte{bulkMarker}); err != nil {
		t.Fatal(err)
	}
	// Let TCP and smux back up and the recent frame activity expire. The
	// sender has data left, but makes no progress while this user stops reading.
	var lastSent int64
	lastProgress := time.Now()
	waitWSSMuxRecoveryCondition(t, 8*time.Second, "a stalled bulk write", func() bool {
		if n := sent.Load(); n != lastSent {
			lastSent, lastProgress = n, time.Now()
		}
		return lastSent >= 512<<10 && lastSent < bulkSize && time.Since(lastProgress) >= 1500*time.Millisecond
	})

	var probes [12]error
	var wg sync.WaitGroup
	for i := range probes {
		wg.Go(func() {
			conn, err := net.DialTimeout("tcp", tun.Entry, time.Second)
			if err != nil {
				probes[i] = err
				return
			}
			defer conn.Close()
			probes[i] = wssmuxEchoWithin(conn, []byte{0x55}, 500*time.Millisecond)
		})
		time.Sleep(25 * time.Millisecond)
	}
	wg.Wait()
	for i, err := range probes {
		if err != nil {
			t.Errorf("fresh stream %d with a healthy sibling carrier: %v", i, err)
		}
	}
	if n := sent.Load(); n != lastSent {
		t.Errorf("bulk sender advanced during the probes: %d → %d bytes", lastSent, n)
	}

	if err := slow.(*net.TCPConn).SetReadBuffer(1 << 20); err != nil {
		t.Fatal(err)
	}
	if err := slow.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := io.CopyN(io.Discard, slow, bulkSize); err != nil {
		t.Fatalf("bulk stream resumed with only %d/%d bytes: %v", n, bulkSize, err)
	}
}
