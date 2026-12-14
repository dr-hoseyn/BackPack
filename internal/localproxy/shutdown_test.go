package localproxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/socks"
)

// Neither endpoint initiates shutdown. Cancelling the service must interrupt
// both copies, including the one waiting for data from the destination.
func TestProxyShutdownRetiresIdleTunnel(t *testing.T) {
	for _, kind := range []Kind{SOCKS5, HTTP} {
		t.Run(string(kind), func(t *testing.T) {
			dst, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			addr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				if kind == HTTP {
					done <- serveHTTP(ctx, addr, nil)
				} else {
					done <- socks.Serve(ctx, addr, nil)
				}
			}()
			waitListening(t, addr)
			var client net.Conn
			if kind == HTTP {
				client, err = net.DialTimeout("tcp", addr, 2*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				client.SetDeadline(time.Now().Add(3 * time.Second))
				fmt.Fprintf(client, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", dst.Addr(), dst.Addr())
				resp, err := http.ReadResponse(bufio.NewReader(client), &http.Request{Method: http.MethodConnect})
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("CONNECT: %v %v", resp, err)
				}
			} else {
				client, err = socks.Dial(addr, "", "", "127.0.0.1", dst.Addr().(*net.TCPAddr).Port)
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
			}
			dst.SetDeadline(time.Now().Add(3 * time.Second))
			peer, err := dst.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("service failed to stop with an idle tunnel")
			}
			for _, c := range []net.Conn{client, peer} {
				c.SetReadDeadline(time.Now().Add(time.Second))
				if _, err := c.Read(make([]byte, 1)); err != io.EOF {
					t.Errorf("%s: expected EOF on shutdown, got %v", c.LocalAddr(), err)
				}
			}
		})
	}
}
