package network

import (
	"context"
	"fmt"
	"net"
	"syscall"
	"time"
)

// TcpDialer opens a connection straight to remoteAddress, by whatever route the
// kernel would choose.
//
// This is the dialer for anything that must not be redirected — above all the
// dial to the local backend, which never leaves the machine, and which a proxy
// or an interface binding meant for the uplink would simply break. It has no
// way to take either, which is what keeps that traffic off them by construction
// rather than by remembering. Tunnel connections use TcpDialerVia.
func TcpDialer(ctx context.Context, remoteAddress string, timeout time.Duration, keepAlive time.Duration, nodelay bool, retry int, SO_RCVBUF int, SO_SNDBUF, mss int) (*net.TCPConn, error) {
	return dialDirectTCP(ctx, remoteAddress, timeout, keepAlive, nodelay, retry, SO_RCVBUF, SO_SNDBUF, mss, false)
}

// DialWSMuxLoopbackBackend opens a WSSMux backend connection. On kernels that
// support it, loopback connects search both parities of the host's configured
// ephemeral port range together.
func DialWSMuxLoopbackBackend(ctx context.Context, address string, timeout, keepAlive time.Duration, buffer, mss int) (*net.TCPConn, error) {
	return dialDirectTCP(ctx, address, timeout, keepAlive, true, 1, buffer, buffer, mss, true)
}

func dialDirectTCP(ctx context.Context, remoteAddress string, timeout, keepAlive time.Duration, nodelay bool, retry, rcvBuf, sndBuf, mss int, fullLoopbackRange bool) (*net.TCPConn, error) {
	conn, err := tcpDialerVia(ctx, nil, remoteAddress, timeout, keepAlive, nodelay, retry, rcvBuf, sndBuf, mss, fullLoopbackRange, TCPCongestion)
	if err != nil {
		return nil, err
	}
	// A direct dial never has proxy bytes to preserve and always stays TCP.
	if tcp, ok := conn.(*net.TCPConn); ok {
		return tcp, nil
	}
	conn.Close()
	return nil, fmt.Errorf("direct TCP dial returned %T", conn)
}

// TcpDialerVia opens a connection to remoteAddress the way out describes: from
// a chosen source address or interface, marked for a routing rule, through a
// proxy, or any combination — and straight to it when out is nil.
//
// The socket is dialled here whatever out says, so it carries the tunnel's
// buffer sizes, congestion control, keepalive and MSS whether it ends up
// talking to the server or to a proxy standing in front of it; only where it
// goes and what handshake follows differ. Anything out asks for that cannot be
// applied fails the attempt, and the retry and backoff below cover it exactly
// as a refused dial would be.
// HTTP proxies may return a connection preserving prefetched tunnel bytes;
// direct, SOCKS and header-only CONNECT dials retain their raw TCP connection.
func TcpDialerVia(ctx context.Context, out *Outbound, remoteAddress string, timeout time.Duration, keepAlive time.Duration, nodelay bool, retry int, SO_RCVBUF int, SO_SNDBUF, mss int) (net.Conn, error) {
	return tcpDialerVia(ctx, out, remoteAddress, timeout, keepAlive, nodelay, retry, SO_RCVBUF, SO_SNDBUF, mss, false, TCPCongestion)
}

func tcpDialerVia(ctx context.Context, out *Outbound, remoteAddress string, timeout, keepAlive time.Duration, nodelay bool, retry, SO_RCVBUF, SO_SNDBUF, mss int, fullLoopbackRange bool, congestion string) (net.Conn, error) {
	var tcpConn *net.TCPConn
	var err error

	// With a proxy the socket is opened to the proxy, and the address the
	// caller asked for becomes what the handshake asks the proxy to reach.
	dialAddress := out.dialAddress(remoteAddress)
	proxy := out.proxy()
	if out != nil && out.MPTCPRequired && (!out.MPTCP || proxy != nil) {
		return nil, fmt.Errorf("strict MPTCP requires a direct MPTCP dial")
	}

	retries := max(retry, 1)   // Always make at least one attempt
	backoff := 1 * time.Second // Initial backoff duration

	for i := 0; i < retries; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// DNS, socket setup and proxy negotiation share one attempt budget.
		attemptCtx := ctx
		cancelAttempt := func() {}
		if timeout > 0 {
			attemptCtx, cancelAttempt = context.WithTimeout(ctx, timeout)
		}
		tcpConn, err = attemptTcpDialer(attemptCtx, dialAddress, out, timeout, keepAlive, nodelay, SO_RCVBUF, SO_SNDBUF, mss, fullLoopbackRange, congestion)
		if err == nil && out != nil && out.MPTCPRequired {
			err = WaitMPTCPSubflows(attemptCtx, tcpConn, out.MPTCPMinSubflows)
		}
		var result net.Conn = tcpConn
		if err == nil && proxy != nil {
			proxyConn := tcpConn
			stop := context.AfterFunc(attemptCtx, func() { proxyConn.Close() })
			remaining := timeout
			if deadline, ok := attemptCtx.Deadline(); ok {
				remaining = time.Until(deadline)
			}
			if err = attemptCtx.Err(); err == nil {
				result, err = connectThrough(tcpConn, proxy, remoteAddress, remaining)
			}
			stop()
			if err != nil {
				err = fmt.Errorf("via %s: %w", proxy, err)
			}
		}
		err = dialContextError(attemptCtx, err)
		if err != nil && tcpConn != nil {
			tcpConn.Close()
		}
		cancelAttempt()
		if err == nil {
			// Connection successful
			return result, nil
		}

		// If this is the last retry, return the error
		if i == retries-1 {
			break
		}

		// A cancelled generation must release its retry worker immediately,
		// including time spent waiting between refused TCP or proxy dials.
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff *= 2 // Exponential backoff (double the wait time after each failure)
	}

	return nil, err
}

// A socket may return a close or timeout error before its context timer runs.
// Preserve the setup outcome so callers can distinguish it from a route error.
func dialContextError(ctx context.Context, err error) error {
	if contextErr := ctx.Err(); contextErr != nil {
		return contextErr
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return err
}

func attemptTcpDialer(
	ctx context.Context,
	remoteAddress string,
	out *Outbound,
	timeout time.Duration,
	keepAlive time.Duration,
	nodelay bool,
	SO_RCVBUF int,
	SO_SNDBUF int,
	mss int,
	fullLoopbackRange bool,
	congestion string,
) (*net.TCPConn, error) {

	// The address is deliberately not resolved here.
	//
	// It used to be, through net.ResolveTCPAddr, which returns exactly one
	// address — the first IPv4 one — and that address was then the only one
	// ever dialled. A server name with several A records is the ordinary way to
	// publish more than one route to the same machine, and it is what an
	// operator reaches for when one IP starts being filtered: add another,
	// leave the name alone. Resolving to a single address threw all of that
	// away. The first record was tried forever, and if it was the blocked one
	// the tunnel simply never connected, while every other record sat there
	// working.
	//
	// Handing the name to the dialer instead gets Go's own behaviour: it
	// resolves the lot and tries them in turn until one answers, splitting the
	// timeout across the attempts, and races IPv4 against IPv6 (RFC 6555) so a
	// host with an AAAA record that does not actually route no longer costs the
	// whole connection. This is what rathole and gost both do, by dialling the
	// name rather than an address.
	localTCPAddr, err := out.localTCPAddrContext(ctx)
	if err != nil {
		return nil, err
	}

	// Options
	dialer := &net.Dialer{
		Control: func(network, address string, s syscall.RawConn) error {
			// No address-reuse options on an outgoing socket: it binds an
			// ephemeral port it has no reason to share, and asking used to
			// abort the dial outright wherever the kernel refused. See
			// reuse_port.go.

			// The interface and fwmark are applied first: they were asked
			// for by name, and a
			// connection that leaves by the wrong link is worse than one that
			// does not leave at all. See outbound.go.
			if err := out.outboundControl(network, address, s); err != nil {
				return err
			}

			return configureTCPDialSocket(s, SO_RCVBUF, SO_SNDBUF, mss, fullLoopbackRange, address, congestion)
		},
		Timeout:         timeout, // Set the connection timeout
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Interval: keepAlive, Count: 9, Idle: 0},
		LocalAddr:       localTCPAddr,
	}

	// Dial by name, so every address it resolves to gets a turn.
	dialer.SetMultipathTCP(out != nil && out.MPTCP)
	conn, err := dialer.DialContext(ctx, "tcp", remoteAddress)
	if err != nil {
		return nil, err
	}

	// Type assert the net.Conn to *net.TCPConn
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		conn.Close()
		return nil, fmt.Errorf("failed to convert net.Conn to *net.TCPConn")
	}

	if out != nil && out.MPTCP && !out.StrictMPTCP {
		ReportMPTCP(tcpConn)
	}
	if !nodelay {
		err = tcpConn.SetNoDelay(false)
		if err != nil {
			tcpConn.Close()
			return nil, fmt.Errorf("failed to set TCP_NODELAY to %v: %w", nodelay, err)
		}
	}

	return tcpConn, nil
}
