package manage

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

func ctAsk(host string, port int, line string) (string, error) {
	return ctAskContext(context.Background(), host, port, line)
}

// Race UDP after a short TCP head start. A blackholed TCP handshake should
// not add five seconds to every progress poll when UDP still works.
func ctAskContext(parent context.Context, host string, port int, line string) (string, error) {
	ctx, cancel := context.WithTimeout(parent, 4*time.Second)
	defer cancel()
	type answer struct {
		value string
		err   error
	}
	parts := strings.Fields(line)
	if len(parts) < 2 {
		return "", fmt.Errorf("a test request requires its secret")
	}
	secret := parts[1]
	answers := make(chan answer, 2)
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	ask := func(network string) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			answers <- answer{err: err}
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		defer stop()
		if deadline, ok := ctx.Deadline(); ok {
			conn.SetDeadline(deadline)
		}
		packet, nonce, err := ctSeal(secret, "request", nil, []byte(line))
		if err != nil {
			answers <- answer{err: err}
			return
		}
		if network == "tcp" {
			err = ctWritePacket(conn, packet)
		} else {
			_, err = conn.Write(packet)
		}
		if err != nil {
			answers <- answer{err: err}
			return
		}
		var plain []byte
		if network == "tcp" {
			var wire []byte
			wire, err = ctReadPacket(conn)
			if err == nil {
				plain, _, err = ctOpen(secret, "reply", nonce, wire)
			}
		} else {
			plain, err = ctReadUDPReply(conn, secret, nonce)
		}
		reply := string(plain)
		if err == nil && strings.TrimSpace(reply) == "" {
			err = io.ErrUnexpectedEOF
		}
		if err == nil && network == "udp" && parts[0] == "result" && strings.HasPrefix(reply, "done ") {
			// Confirm receipt from the socket that received the verdict.
			// Older coordinators ignore this one-way message.
			if ack, _, sealErr := ctSeal(secret, "request", nil, []byte("result-ack "+secret)); sealErr == nil {
				_, _ = conn.Write(ack)
			}
		}

		answers <- answer{strings.TrimSpace(reply), err}
	}
	go ask("tcp")
	timer := time.NewTimer(150 * time.Millisecond)
	defer timer.Stop()
	launched := false
	completed := 0
	var last error
	for {
		select {
		case a := <-answers:
			completed++
			if a.err == nil {
				return a.value, nil
			}
			last = a.err
			if !launched {
				launched = true
				go ask("udp")
			}
			if completed == 2 {
				return "", fmt.Errorf("test coordinator did not answer TCP or UDP: %w", last)
			}
		case <-timer.C:
			if !launched {
				launched = true
				go ask("udp")
			}
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// UDP can deliver a delayed datagram from an earlier request. Keep reading
// within the existing socket deadline until a reply matches this request.
func ctReadUDPReply(conn net.Conn, secret string, requestNonce []byte) ([]byte, error) {
	buf := make([]byte, 65535)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return nil, err
		}
		plain, _, err := ctOpen(secret, "reply", requestNonce, buf[:n])
		if err == nil {
			return plain, nil
		}
	}
}
