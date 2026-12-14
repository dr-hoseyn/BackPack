package socks

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

// Wait until the server has read the greeting, then cancel while the client
// either holds a partial request or owns an active UDP association.
func TestCancelSOCKSClient(t *testing.T) {
	for _, udp := range []bool{false, true} {
		name := "handshake"
		if udp {
			name = "udp"
		}
		t.Run(name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			client, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			client.SetDeadline(time.Now().Add(3 * time.Second))
			server, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan struct{})
			go func() { defer close(done); handle(ctx, server, nil) }()
			if _, err := client.Write([]byte{ver5, 1, authNone}); err != nil {
				t.Fatal(err)
			}
			var greeting [2]byte
			if _, err := io.ReadFull(client, greeting[:]); err != nil || greeting != [2]byte{ver5, authNone} {
				t.Fatalf("greeting %x: %v", greeting, err)
			}
			var addr *net.UDPAddr
			if udp {
				if _, err := client.Write([]byte{ver5, cmdUDP, 0, atypIPv4, 0, 0, 0, 0, 0, 0}); err != nil {
					t.Fatal(err)
				}
				var reply [10]byte
				if _, err := io.ReadFull(client, reply[:]); err != nil || reply[1] != repOK || reply[3] != atypIPv4 {
					t.Fatalf("association %x: %v", reply, err)
				}
				addr = &net.UDPAddr{IP: net.IP(reply[4:8]), Port: int(binary.BigEndian.Uint16(reply[8:]))}
			}
			cancel()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("handler outlived cancellation")
			}
			if _, err := client.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("control socket: %v", err)
			}
			if udp {
				relay, err := net.ListenUDP("udp", addr)
				if err != nil {
					t.Fatalf("association still owns %s: %v", addr, err)
				}
				relay.Close()
			}
		})
	}
}
