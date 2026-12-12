package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func TestWSMuxHalfCloseTimeoutClosesIdleForward(t *testing.T) {
	testMuxHalfCloseTimeout(t, "wsmux", "wssmux")
}

func testMuxHalfCloseTimeout(t *testing.T, transports ...string) {
	for _, transport := range transports {
		for _, role := range []string{"server", "client"} {
			t.Run(transport+"/"+role, func(t *testing.T) {
				backend, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer backend.Close()
				ctx := t.Context()
				go func() {
					for {
						conn, err := backend.Accept()
						if err != nil {
							return
						}
						go func() {
							defer conn.Close()
							// Echo requests, then hold the write half open even
							// after the forwarded connection has sent its FIN.
							_, _ = io.Copy(conn, conn)
							<-ctx.Done()
						}()
					}
				}()

				tunnelPort, entryPort := freePort(t), freePort(t)
				const token = "wsmux-half-close-idle-token-0123456789"
				srv := baseServerConfig(transport, tunnelPort, entryPort, backend.Addr().String(), token)
				cli := baseClientConfig(transport, fmt.Sprintf("127.0.0.1:%d", tunnelPort), token, nil)
				if transport == "mptcpmux" {
					srv.TLSCertFile, srv.TLSKeyFile = testCert(t)
					cli.WSSCAFile = srv.TLSCertFile
					cli.ConnectionPool = 2
					cli.WSMuxMaxSessions = 2
					srv.WSSMuxMaxSessions = 2
				}
				if role == "server" {
					srv.HalfCloseTimeout = 1
				} else {
					cli.HalfCloseTimeout = 1
				}
				tun := runPair(t, srv, cli, entryPort, tunnelPort)
				if err := tun.waitReady(tunnelReadyTimeout); err != nil {
					t.Fatal(err)
				}

				user, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", entryPort), 3*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer user.Close()
				user.SetDeadline(time.Now().Add(5 * time.Second))
				payload := []byte("the forwarded connection is working")
				if _, err := user.Write(payload); err != nil {
					t.Fatal(err)
				}
				got := make([]byte, len(payload))
				if _, err := io.ReadFull(user, got); err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("forwarded reply = %q, err = %v", got, err)
				}
				if err := user.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				if _, err := user.Read(got[:1]); !errors.Is(err, io.EOF) {
					t.Fatalf("idle forwarded connection should end with EOF: %v", err)
				}
				if elapsed := time.Since(start); elapsed < 750*time.Millisecond {
					t.Fatalf("relay closed before the idle timeout: %s", elapsed)
				}
			})
		}
	}
}
