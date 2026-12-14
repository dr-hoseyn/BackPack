package network

import (
	"crypto/sha256"
	"fmt"
	"math/rand"
	"net"
	"os"
	"testing"
	"time"
)

// Isolate the kernel from TLS, WebSocket, pooling and multiplexer choices.
// The tiny requests are SHA-256 verified before their digests are returned.
func TestRawPacing(t *testing.T) {
	if os.Getenv("HY_ISOLATED") != "1" || os.Getenv("HY_RAW") != "1" {
		t.Skip("requires a disposable guest")
	}
	for _, tiny := range []int{0, 2, 8} {
		for _, mp := range []bool{false, true} {
			t.Run(fmt.Sprintf("multi=%v/warm=%d", mp, tiny), func(t *testing.T) {
				listener, addr := pathListener(t, mp)
				defer listener.Close()
				d := net.Dialer{Timeout: 5 * time.Second}
				d.SetMultipathTCP(mp)
				c, e := d.DialContext(t.Context(), "tcp4", addr)
				if e != nil {
					t.Fatal(e)
				}
				defer c.Close()
				peer, e := listener.Accept()
				if e != nil {
					t.Fatal(e)
				}
				defer peer.Close()
				tcp := c.(*net.TCPConn)
				for _, sock := range []*net.TCPConn{tcp, peer.(*net.TCPConn)} {
					if active, e := sock.MultipathTCP(); e != nil || active != mp || labCongestion(sock) != "bbr" {
						t.Fatal(active, e, labCongestion(sock))
					}
				}
				check := func() {
					p := auditPaths(t, hybridPair{carrier: tcp}, mp)
					if mp && len(p) != 1 {
						t.Fatal(p)
					}
				}
				check()
				send := func(data []byte) time.Duration {
					start := time.Now()
					for _, sock := range []net.Conn{c, peer} {
						if e := sock.SetDeadline(start.Add(10 * time.Second)); e != nil {
							t.Fatal(e)
						}
					}
					result := make(chan auditReceipt, 1)
					go func() { result <- auditEndpoint(peer, nil, data, make([]byte, len(data)), start) }()
					a := auditEndpoint(c, data, nil, nil, start)
					b := <-result
					dt := time.Since(start)
					if a.Written != len(data) || a.AckRead != 32 || b.Received != len(data) || b.AckWritten != 32 || a.ReadError != "" || a.WriteError != "" || b.ReadError != "" || b.WriteError != "" || dt > 10*time.Second {
						t.Fatal(a, b, dt)
					}
					return dt
				}
				buf := make([]byte, 1<<20)
				rand.New(rand.NewSource(317)).Read(buf)
				for i := range tiny {
					small := sha256.Sum256([]byte{byte(i)})
					send(small[:])
				}
				before, e := deliverySample(tcp, mp)
				if e != nil {
					t.Fatal(e)
				}
				dt := send(buf)
				after, e := deliverySample(tcp, mp)
				if e != nil {
					t.Fatal(e)
				}
				check()
				auditLog(t, map[string]any{"raw_mptcp": mp, "warm": tiny, "before": before, "after": after, "ns": dt.Nanoseconds(), "verified": true})
			})
		}
	}
}
