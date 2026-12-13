package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
)

// Let two established exchanges resume before two new users arrive. Cut
// both resumed carriers after the backend has received the new requests,
// but before it replies. Replaying a request cannot rescue this test.
func TestWSSMuxShortRepliesDuringDoubleCut(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			backend, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			tunnelPort, entryPort := freePort(t), freePort(t)
			const token = "wssmux-resumed-carriers"
			server := baseServerConfig("wssmux", tunnelPort, entryPort, backend.Addr().String(), token)
			path := newControlledPath(t, server.BindAddr)
			client := baseClientConfig("wssmux", path.addr, token, nil)
			server.MuxVersion, client.MuxVersion = version, version
			const pool = 4
			client.ConnectionPool, client.WSMuxMaxSessions = pool, pool
			tun := runPair(t, server, client, entryPort, tunnelPort)
			collector := metrics.NewCollector("", "", "", "", nil, nil)
			waitWSSMuxRecoveryCondition(t, 5*time.Second, "full carrier pool", func() bool {
				stats := collector.Snapshot().WSMuxAdmission
				return len(path.transferred()) == pool+1 && stats != nil && stats.Carriers == pool
			})
			open := func() (net.Conn, net.Conn) {
				t.Helper()
				user, err := net.DialTimeout("tcp", tun.Entry, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { user.Close() })
				deadline := time.Now().Add(5 * time.Second)
				if err := backend.SetDeadline(deadline); err != nil {
					t.Fatal(err)
				}
				peer, err := backend.Accept()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { peer.Close() })
				if err := peer.SetDeadline(deadline); err != nil {
					t.Fatal(err)
				}
				return user, peer
			}
			payload := randomPayload(t, 2<<10)
			users := make([]net.Conn, pool)
			carriers := make([]net.Conn, pool)
			for i := range users {
				user, peer := open()
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = io.Copy(struct{ io.Writer }{peer}, struct{ io.Reader }{peer})
				}()
				t.Cleanup(func() { peer.Close(); <-done })
				users[i] = user
				carriers[i] = wssmuxEchoCarrier(t, path, user, payload)
			}
			if carriers[0] == carriers[1] {
				t.Fatal("need two distinct carriers to cut")
			}
			time.Sleep(1100 * time.Millisecond)
			for i := range 2 {
				if wssmuxEchoCarrier(t, path, users[i], payload) != carriers[i] {
					t.Fatal("established user moved")
				}
			}
			var fresh, pending [2]net.Conn
			for i := range fresh {
				fresh[i], pending[i] = open()
				if err := fresh[i].SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if _, err := fresh[i].Write([]byte{byte(i)}); err != nil {
					t.Fatal(err)
				}
				var req [1]byte
				if _, err := io.ReadFull(pending[i], req[:]); err != nil || req[0] != byte(i) {
					t.Fatalf("request %d: %v %v", i, req, err)
				}
			}
			path.mu.Lock()
			for _, carrier := range carriers[:2] {
				if flow := path.active[carrier]; flow != nil {
					flow.stop()
				}
			}
			path.mu.Unlock()
			for _, user := range users[:2] {
				if err := user.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				var b [1]byte
				var timeout net.Error
				if _, err := user.Read(b[:]); err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
					t.Fatalf("carrier did not close: %v", err)
				}
			}
			for i, user := range fresh {
				reply := []byte{byte(i), 0x53}
				if _, err := pending[i].Write(reply); err != nil {
					t.Errorf("backend reply %d: %v", i, err)
					continue
				}
				var got [2]byte
				if _, err := io.ReadFull(user, got[:]); err != nil || !bytes.Equal(got[:], reply) {
					t.Errorf("fresh reply %d: %x %v", i, got, err)
				}
			}
		})
	}
}
