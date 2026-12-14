package network

import (
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"testing"
	"time"
)

// Reproduce the one-write transaction used by the WAN audit. Both peers
// run in one isolated guest. Neither a successful Write nor local receipt
// of the full payload is sufficient without the digest returning.
func TestHybridDigest(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_CASE") != "digest" {
		t.Skip("isolated digest fixture")
	}
	mode := os.Getenv("HY_MODE")
	for _, size := range []int{64 << 10, 256 << 10, 1 << 20} {
		for _, dir := range []string{"download", "upload"} {
			t.Run(fmt.Sprintf("%s/%d", dir, size), func(t *testing.T) {
				pair := makeHybridPair(t, mode)
				t.Cleanup(pair.close)
				client, err := pair.open()
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				// Reverse WSSMux announces the new stream with its first write.
				syncBy := time.Now().Add(6 * time.Second)
				check := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				write := func(c net.Conn, tag byte) {
					n, err := c.Write([]byte{tag})
					check(err)
					if n != 1 {
						t.Fatal(io.ErrShortWrite)
					}
				}
				read := func(c net.Conn, tag byte) {
					var b [1]byte
					_, err := io.ReadFull(c, b[:])
					check(err)
					if b[0] != tag {
						t.Fatal("sync mismatch")
					}
				}
				check(client.SetDeadline(syncBy))
				if mode != "mptcp" {
					write(client, 20)
				}
				server, err := pair.accept()
				check(err)
				defer server.Close()
				check(server.SetDeadline(syncBy))
				if mode == "mptcp" {
					write(server, 20)
				} else {
					client, server = server, client
				}
				read(client, 20)
				write(client, 21)
				read(server, 21)
				if mode != "wssmux" {
					raw := pair.carrier
					if mode == "mptcp" {
						raw = client.(*net.TCPConn)
					}
					paths, err := hybridPaths(raw)
					check(err)
					if len(paths) != 1 {
						t.Fatalf("expected one subflow, got %d", len(paths))
					}
				}
				send, recv := server, client
				if dir == "upload" {
					send, recv = client, server
				}
				write(recv, 22)
				read(send, 22)
				data, buf := make([]byte, size), make([]byte, size)
				rand.New(rand.NewSource(317)).Read(data)
				start := time.Now()
				deadline := start.Add(10 * time.Second)
				check(recv.SetDeadline(deadline))
				check(send.SetDeadline(deadline))
				type receipt struct {
					n, written int
					err        error
				}
				result := make(chan receipt, 1)
				go func() {
					var r receipt
					r.n, r.err = io.ReadFull(recv, buf)
					if r.err == nil {
						hash := sha256.Sum256(buf)
						r.written, r.err = recv.Write(hash[:])
						if r.written != len(hash) && r.err == nil {
							r.err = io.ErrShortWrite
						}
					}
					result <- r
				}()
				want := sha256.Sum256(data)
				n, err := send.Write(data)
				var digest [sha256.Size]byte
				got := 0
				if n != size && err == nil {
					err = io.ErrShortWrite
				}
				if err == nil {
					got, err = io.ReadFull(send, digest[:])
				}
				elapsed := time.Since(start)
				if err != nil {
					recv.Close()
				}
				r := <-result
				ok := err == nil && r.err == nil && r.n == size && digest == want && elapsed <= 10*time.Second
				t.Logf("DIGEST %s %d sent=%d received=%d digest_written=%d digest_read=%d elapsed_ms=%.3f verified=%t", dir, size, n, r.n, r.written, got, float64(elapsed)/1e6, ok)
				if !ok {
					t.Fatalf("sender %v, receiver %v, hash matched %t", err, r.err, digest == want)
				}
			})
		}
	}
}
