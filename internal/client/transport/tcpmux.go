package transport

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/handlers"
	"github.com/backpack/backpack/internal/utils/network"

	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

type TcpMuxTransport struct {
	// The generations of this transport and what outlives them: see
	// lifecycle.go.
	lifecycle

	config *TcpMuxConfig
	// muxV1/muxV2 are both built up front so that adopting the server's
	// version costs nothing per session; muxVersion is the one in force.
	muxV1      *smux.Config
	muxV2      *smux.Config
	muxVersion atomic.Int32
	// poolNonce is what the server issued for this run; every pool connection
	// presents it so the server need not judge them by source address. Empty
	// against a server too old to issue one.
	poolNonce network.PoolNonce
	// legacyServer decides which handshake to ask for, and remembers what this
	// server has actually proved about itself. It is re-armed on restart: the
	// fallback is a guess drawn from a closed connection, and a closed
	// connection is far more often a dead path than an old server.
	legacyServer legacyProbe
	sessions     muxPoolSessions
	poolReady    chan struct{}
	poolLost     chan struct{}
}

type TcpMuxConfig struct {
	HalfClose   time.Duration
	MaxSessions int
	Secure      mptcpmux.Transport
	TCPFWD      bool
	RemoteAddr  string
	// Endpoints rotates through the server addresses (primary + fallbacks)
	// so a filtered IP or blocked port does not stop the tunnel.
	Endpoints        *network.Endpoints
	Token            string
	SnifferLog       string
	Nodelay          bool
	Sniffer          bool
	KeepAlive        time.Duration
	RetryInterval    time.Duration
	DialTimeOut      time.Duration
	MuxVersion       int
	MaxFrameSize     int
	MaxReceiveBuffer int
	MaxStreamBuffer  int
	ConnPoolSize     int
	AggressivePool   bool
	MSS              int
	SO_RCVBUF        int
	SO_SNDBUF        int
	// Outbound says how the connections that reach the tunnel server leave
	// this machine: through a proxy, from a chosen source address or
	// interface, under a routing mark. Nil dials directly. None of it is ever
	// applied to the dial to the local backend — see network/outbound.go.
	Outbound *network.Outbound
}

func NewMuxClient(parentCtx context.Context, config *TcpMuxConfig, logger *logrus.Logger) *TcpMuxTransport {
	// Initialize the TcpTransport struct
	muxSettings := network.MuxSettings{
		MaxFrameSize:     config.MaxFrameSize,
		MaxReceiveBuffer: config.MaxReceiveBuffer,
		MaxStreamBuffer:  config.MaxStreamBuffer,
	}
	client := &TcpMuxTransport{
		muxV1:    network.SmuxConfig(1, muxSettings),
		muxV2:    network.SmuxConfig(2, muxSettings),
		config:   config,
		poolLost: make(chan struct{}, 1),
	}
	if config.Secure != nil {
		client.poolReady = make(chan struct{}, 1)
		client.poolDialReleased = make(chan struct{}, 1)
		client.muxV2 = network.SecureMuxConfig(muxSettings)
	}
	if config.TCPFWD {
		client.muxV1.KeepAliveInterval = network.TCPFWDNUM3KeepAlive
	}

	client.firstGeneration(parentCtx, logger, usageSpec{snifferLog: config.SnifferLog, sniffer: config.Sniffer})
	return client
}

func (c *TcpMuxTransport) Start() {

	c.status.set("Disconnected (TCPMUX)")

	c.state.Go(c.channelDialer)
}

func (c *TcpMuxTransport) Restart() {
	c.restart(nil, func() {
		// See TcpTransport.Restart: a fresh nonce and a fresh handshake, and
		// the mux version is negotiated again with it.
		c.poolNonce.Clear()
		c.legacyServer.reset()
		c.muxVersion.Store(0)
		drain(c.poolLost)
		drain(c.poolReady)
	}, c.Start)
}

func (c *TcpMuxTransport) dial(ctx context.Context, addr string, nodelay bool, rcv, snd, mss int) (net.Conn, error) {
	raw, err := network.TcpDialerVia(ctx, c.config.Outbound, addr, c.config.DialTimeOut, c.config.KeepAlive, nodelay, 3, rcv, snd, mss)
	if c.config.Secure == nil {
		return raw, err
	}
	if err != nil {
		mptcpmux.DialFailed()
		return nil, err
	}
	return c.config.Secure.Wrap(ctx, raw)
}

func (c *TcpMuxTransport) channelDialer() {
	c.logger.Info("attempting to establish a new tcpmux control channel connection...")

	// One backoff for this reconnect loop (see backoff.go): fixed-interval
	// retries become exponential, so a sustained outage is probed a few times a
	// minute rather than every second.
	bo := newBackoff(c.config.RetryInterval)
	ctx := c.state.Ctx()

	for {
		select {
		case <-ctx.Done():
			return
		default:
			raw, err := c.dial(ctx, c.config.Endpoints.Current(), true, 0, 0, 0)
			if err != nil {
				c.logger.Errorf("channel dialer: %v", err)
				// The current endpoint did not answer — move to the next one so a
				// filtered IP or blocked port cannot stall the tunnel forever.
				if next := c.config.Endpoints.Rotate(); c.config.Endpoints.Len() > 1 {
					c.logger.Infof("trying next server endpoint: %s", next)
				}
				bo.Wait(ctx)
				continue
			}

			var tunnelConn net.Conn = raw
			stop := func() bool { return true }
			if c.config.TCPFWD {
				stop = context.AfterFunc(ctx, func() { raw.Close() })
				setup, err := network.TCPFWDXMPPClientConn(raw, c.config.Token, c.config.DialTimeOut)
				if err != nil {
					stop()
					raw.Close()
					c.logger.Errorf("tcpfwd XMPP control handshake: %v", err)
					c.config.Endpoints.Rotate()
					bo.Wait(ctx)
					continue
				}
				tunnelConn = setup
			}
			closeAttempt := func() {
				stop()
				tunnelConn.Close()
			}

			// Sending security token. The nonce-carrying handshake is asked
			// for first; a server that predates it closes the connection
			// without answering, which is what flips the fallback below.
			signal := c.legacyServer.signal()
			err = utils.SendBinaryTransportStringWithin(tunnelConn, c.config.Token, signal, 10*time.Second)
			if err != nil {
				c.logger.Errorf("failed to send security token: %v", err)
				closeAttempt()
				bo.Wait(ctx)
				continue
			}

			// Set a read deadline for the token response
			if err := tunnelConn.SetReadDeadline(time.Now().Add(controlAckTimeout)); err != nil {
				c.logger.Errorf("failed to set read deadline: %v", err)
				closeAttempt()
				bo.Wait(ctx)
				continue
			}
			// Receive response
			message, ackSignal, err := utils.ReceiveBinaryTransportString(tunnelConn)
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					c.logger.Warn("timeout while waiting for control channel response")
				} else {
					c.logger.Errorf("failed to receive control channel response: %v", err)
					if !c.config.TCPFWD && c.config.Secure == nil {
						c.legacyServer.miss(c.logger, signal)
					}
				}
				closeAttempt() // Close connection on error or timeout
				bo.Wait(ctx)
				continue
			}
			// Resetting the deadline (removes any existing deadline)
			tunnelConn.SetReadDeadline(time.Time{})

			// A refusal is an answer, and a far more useful one than the
			// silence it replaces. It is not a reason to fall back: the server
			// understood the handshake perfectly and declined it.
			if why, refused := refusalReason(message, ackSignal); refused {
				c.logger.Error("the tunnel was refused — " + why)
				c.legacyServer.ack(ackSignal)
				closeAttempt()
				bo.Wait(ctx)
				continue
			}
			token, nonce, muxVersion := decodeControlAck(message, ackSignal)
			if c.config.Secure != nil && (ackSignal != utils.SG_ChanV2 || nonce == "" || muxVersion != 2) {
				c.logger.Warn("mptcpmux requires a pool nonce and smux v2")
				closeAttempt()
				bo.Wait(ctx)
				continue
			}
			if c.config.TCPFWD && (ackSignal != utils.SG_ChanV2 || nonce == "") {
				c.logger.Warn("tcpfwd XMPP requires an authenticated pool nonce")
				closeAttempt()
				bo.Wait(ctx)
				continue
			}

			if token == c.config.Token {
				// The server answered, so whatever it answered with is what it
				// speaks — proof that outranks any later closed connection.
				c.legacyServer.ack(ackSignal)
				// Before the control channel is published, so the pool
				// connections poolMaintainer starts below already have it.
				c.poolNonce.Set(nonce)
				// Settled before the pool starts, so no session is ever built
				// on a version the server has not confirmed.
				c.setMuxVersion(muxVersion)
				// The engine knows it holds a control channel; the watchdog reads that
				// rather than the socket table, which shows a socket long after the
				// tunnel behind it has stopped working. See metrics.Snapshot.Connected.
				if !c.state.SetConn(tunnelConn) {
					stop()
					return
				}
				stop()
				if c.config.Secure != nil {
					mptcpmux.ControlEstablished()
					c.logger.Info("mptcpmux control verified (MPTCP, TLS 1.3, smux v2)")
				}
				metrics.ReportPeer(tunnelConn.RemoteAddr().String())
				c.logger.Infof("control channel established successfully (mux version %d)", c.muxVersion.Load())

				c.status.set("Connected (TCPMux)")

				c.state.Go(c.poolMaintainer)
				loop := c.control()
				c.state.Go(func() { loop.run() })

				return
			} else {
				c.logger.Errorf("invalid token received (does not match the server's token). Retrying...")
				closeAttempt() // Close connection if the token is invalid
				bo.Wait(ctx)
				continue
			}
		}
	}

}

// poolMaintainer keeps the pool the right size. The policy is poolSizer's,
// shared with every other client transport — see poolmaintain.go.
func (c *TcpMuxTransport) poolMaintainer() {
	var sessions *muxPoolSessions
	if c.config.TCPFWD {
		sessions = &c.sessions
	}
	p := poolSizer{
		mux:         true,
		ctx:         c.state.Ctx(),
		log:         c.logger,
		size:        c.config.ConnPoolSize,
		aggressive:  c.config.AggressivePool,
		open:        &c.poolConnections,
		taken:       &c.loadConnections,
		shrink:      c.controlFlow,
		dial:        c.tunnelDialer,
		spawn:       c.state.Go,
		pending:     &c.dialingConnections,
		maxSize:     c.poolLimit(),
		sessions:    sessions,
		sessionLost: c.poolLost,
	}
	if c.config.Secure != nil {
		p.sessions = &c.sessions
		p.adaptiveWS = true
		p.sessionReady = c.poolReady
		p.maxPending = securePendingLimit
		p.startReservedDial = c.startSecureDial
		p.dialSlotReleased = c.poolDialReleased
	}
	p.maintain()
}

func (c *TcpMuxTransport) poolLimit() int {
	if c.config.Secure != nil && c.config.MaxSessions > 0 {
		return max(c.config.ConnPoolSize, c.config.MaxSessions)
	}
	if c.config.TCPFWD {
		return config.TCPFWDMaxPool
	}
	return muxPoolLimit(c.config.ConnPoolSize)
}

// control is this generation's control loop. See controlLoop.
func (c *TcpMuxTransport) control() controlLoop {
	loop := c.lifecycle.control(controlwire.Net(c.state.Conn()), c.config.KeepAlive, c.tunnelDialer, c.Restart)
	if c.config.TCPFWD {
		loop.idleTimeout = network.TCPFWDIdleTimeout
		loop.echoBeats = true
	}
	return loop
}

const securePendingLimit = 16

func (c *TcpMuxTransport) startSecureDial(target int) bool {
	ready, ok := c.beginPoolDial(min(target, c.poolLimit()), securePendingLimit)
	if !ok {
		return false
	}
	if !c.state.tryGo(func() { c.dialReserved(ready) }) {
		ready()
		return false
	}
	return true
}

func (c *TcpMuxTransport) tunnelDialer() {
	pending := 0
	if c.config.Secure != nil {
		pending = securePendingLimit
	}
	ready, ok := c.beginPoolDial(c.poolLimit(), pending)
	if !ok {
		return
	}
	c.dialReserved(ready)
}

func (c *TcpMuxTransport) dialReserved(ready func()) {
	defer ready()

	c.logger.Debugf("initiating new tunnel connection to address %s", c.config.RemoteAddr)

	// Dial to the tunnel server
	// Next() rather than Current(): with load balancing enabled the pool
	// spreads its connections over every configured endpoint, so one
	// congested route only slows its own share of the traffic.
	tunnelConn, err := c.dial(c.state.Ctx(), c.config.Endpoints.Next(), c.config.Nodelay, c.config.SO_RCVBUF, c.config.SO_SNDBUF, c.config.MSS)
	if err != nil {
		c.logger.Errorf("tunnel server dialer: %v", err)

		return
	}

	defer c.state.Own(tunnelConn)()

	var setup *network.TCPFWDXMPPConn
	var announcement net.Conn = tunnelConn
	if c.config.TCPFWD {
		setup, err = network.TCPFWDXMPPClientConn(tunnelConn, c.config.Token, c.config.DialTimeOut)
		if err != nil {
			c.logger.Debugf("tcpfwd XMPP data handshake: %v", err)
			return
		}
		announcement = setup
	}

	// Say what this connection is, so the server admits it on the nonce rather
	// than on the address it happened to dial out from.
	nonce := c.poolNonce.Get()
	retirement := setup != nil && setup.AdaptivePool
	if retirement {
		nonce, err = network.EncodeNUM3Pool(nonce, c.config.ConnPoolSize)
		if err != nil {
			c.logger.Errorf("invalid tcpfwd pool settings: %v", err)
			return
		}
	}
	if err := announcePoolConn(announcement, nonce); err != nil {
		c.logger.Debugf("tunnel dialer: failed to announce the pool connection: %v", err)
		tunnelConn.Close()
		return
	}

	var dataConn net.Conn = tunnelConn
	if setup != nil {
		dataConn = setup.DataConn()
	}

	// Increment active connections counter
	atomic.AddInt32(&c.poolConnections, 1)
	ready()

	c.handleSession(dataConn, retirement)
}

func (c *TcpMuxTransport) handleSession(tunnelConn net.Conn, retirement bool) {
	ctx := c.state.Ctx()
	established := false
	defer func() {
		atomic.AddInt32(&c.poolConnections, -1)
		if established && ctx.Err() == nil {
			select {
			case c.poolLost <- struct{}{}:
			default:
			}
		}
	}()

	// SMUX server
	var progress *network.MuxWriteProgress
	if c.config.HalfClose > 0 {
		progress = new(network.MuxWriteProgress)
	}
	session, err := network.NewWatchedStreamSession(tunnelConn, c.smuxCfg(), smux.Server, nil, progress)
	if err != nil {
		c.logger.Errorf("failed to create mux session: %v", err)
		return
	}

	if c.config.Secure != nil {
		mptcpmux.TrackSession(tunnelConn, session)
		established = true
		defer c.sessions.add(session, false, false, nil)()
		select {
		case c.poolReady <- struct{}{}:
		default:
		}
		backend := c.backend()
		backend.relayFrame = c.muxV2.MaxFrameSize
		backend.relayBudget = handlers.NewMuxRelayBufferBudget(c.muxV2.Version)
		backend.muxProgress = progress
		backend.halfClose = c.config.HalfClose
		backend.carrierDone = session.CloseChan()
		backend.muxOwnerDone = ctx.Done()
		c.serveSessionWithClose(session, tunnelConn.RemoteAddr(), backend, session.CloseAsync)
		select {
		case <-session.WireClosed():
		case <-ctx.Done():
		}
		return
	}
	established = true
	if c.config.TCPFWD {
		defer c.sessions.add(session, retirement, false, nil)()
	}
	c.serveSession(session, tunnelConn.RemoteAddr(), c.backend())
}

// setMuxVersion adopts the version the server settled on. A legacy server sends
// none, and both ends then keep to their own configuration, exactly as they did
// before there was anything to agree about.
func (c *TcpMuxTransport) setMuxVersion(negotiated int) {
	if negotiated != 1 && negotiated != 2 {
		negotiated = c.config.MuxVersion
		if negotiated != 1 && negotiated != 2 {
			// Nothing configured and nothing negotiated: the peer predates the
			// handshake, so it can only be speaking version 1.
			negotiated = 1
		}
	}
	c.muxVersion.Store(int32(negotiated))
}

// smuxCfg returns the session configuration for the version in force.
func (c *TcpMuxTransport) smuxCfg() *smux.Config {
	if c.muxVersion.Load() == 2 {
		return c.muxV2
	}
	return c.muxV1
}

// backend is how this transport's users reach the local service. See
// backend.go.
func (c *TcpMuxTransport) backend() backendOpts {
	return backendOpts{
		dialTimeout: c.config.DialTimeOut,
		keepAlive:   c.config.KeepAlive,
		rcvBuf:      c.config.SO_RCVBUF,
		sndBuf:      c.config.SO_SNDBUF,
		mss:         c.config.MSS,
		sniffer:     c.config.Sniffer,
	}
}
