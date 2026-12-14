package client

import (
	"context"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/carrier"
	"github.com/backpack/backpack/internal/client/transport"
	"github.com/backpack/backpack/internal/debugserver"
	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/backpack/backpack/internal/tunnel/adaptive"
	"github.com/backpack/backpack/internal/tunnel/chain"
	"github.com/backpack/backpack/internal/tunnel/naive"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/handlers"
	"github.com/backpack/backpack/internal/utils/network"

	"github.com/sirupsen/logrus"
)

// Client encapsulates the client configuration and state
type Client struct {
	config *config.ClientConfig
	ctx    context.Context
	cancel context.CancelFunc
	logger *logrus.Logger
}

func NewClient(cfg *config.ClientConfig, parentCtx context.Context) *Client {
	ctx, cancel := context.WithCancel(parentCtx)
	// One process runs one tunnel, so the socket tuning is process-wide.
	network.SetPinTCPBuffers(cfg.SOPinTCP)
	// Off unless this tunnel asked for it; see handlers/zerocopy.go.
	handlers.SetZeroCopy(cfg.ZeroCopy)
	// Loopback unless this tunnel asked otherwise; see web/monitorhttp.go.
	return &Client{
		config: cfg,
		ctx:    ctx,
		cancel: cancel,
		logger: utils.NewLoggerWithFormat(cfg.LogLevel, cfg.LogFormat),
	}
}

// Start starts the client and begins dialing the tunnel server.
func (c *Client) Start() {
	// Profiling endpoint, off unless explicitly enabled in the config. Bound to
	// loopback: pprof is unauthenticated and its heap dump would expose the
	// tunnel token. Reach it with `ssh -L 6061:127.0.0.1:6061 root@server`.
	// It is tied to this generation's context, and Start does not return until
	// it has let go of the port; see the same block in internal/server.
	if c.config.PPROF {
		pprofStopped := make(chan struct{})
		go func() {
			defer close(pprofStopped)
			c.logger.Info("pprof listening on 127.0.0.1:6061 (loopback only)")
			if err := debugserver.Serve(c.ctx, "127.0.0.1:6061"); err != nil {
				c.logger.Errorf("pprof server stopped: %v", err)
			}
		}()
		defer func() { <-pprofStopped }()
	}

	c.logger.Infof("client with remote address %s started successfully", c.config.RemoteAddr)

	// One rotating endpoint list shared by every transport: the primary
	// address plus any fallbacks, so a filtered IP or blocked port is
	// retried against the next option instead of stalling the tunnel.
	endpoints := network.NewEndpoints(c.config.RemoteAddr, c.config.FallbackAddrs...)
	if endpoints.Len() > 1 {
		c.logger.Infof("%d server endpoints configured (failover enabled)", endpoints.Len())
	}
	// With balancing on, new data connections are spread over every endpoint
	// rather than all following the control channel.
	if c.config.LoadBalance && endpoints.Len() > 1 {
		endpoints.SetSpread(true)
		c.logger.Infof("load balancing enabled across %d endpoints", endpoints.Len())
	}
	// Health scoring overrides round-robin spreading. The active carrier
	// determines which dials should follow the preferred route.
	if c.config.HealthFailover && endpoints.Len() > 1 {
		stopHealth := startHealthSteering(c.ctx, endpoints, 5*time.Second, func(m string) { c.logger.Info(m) })
		defer stopHealth()
	}

	// Built once for every transport that can use it. The configuration was
	// already validated at load time, so a failure here would mean the file
	// changed underneath us; dialling directly is the safe reading, and it is
	// said out loud rather than assumed.
	outbound, err := buildOutbound(c.config)
	if err != nil {
		c.logger.Errorf("ignoring the configured outbound settings and dialling directly: %v", err)
		outbound = nil
	}
	if len(c.config.Paths) != 0 {
		paths, err := adaptive.StartClient(c.ctx, c.config, c.logger)
		if err != nil {
			c.logger.Errorf("managed paths could not start: %v", err)
			return
		}
		defer paths.Close()
		proxy, err := network.ParseProxy(paths.ProxyURL())
		if err != nil {
			c.logger.Error("invalid managed paths proxy")
			return
		}
		outbound = &network.Outbound{Proxy: proxy, PoolObserver: paths}
		if c.config.NativeSing().NativeUDP {
			pc, peer, err := paths.PacketConn()
			if err != nil {
				c.logger.Errorf("native managed paths could not start: %v", err)
				return
			}
			closeNative, err := c.startNativePacket(pc, peer)
			if err != nil {
				c.logger.Errorf("native managed paths could not start: %v", err)
				return
			}
			defer closeNative()
		}
	} else if c.config.Managed() {
		helper, err := naive.StartWithRetry(c.ctx, c.logger, func() (*naive.Helper, error) {
			if c.config.Connect.Enabled() {
				return naive.StartConnectClient(c.ctx, c.config, c.logger)
			}
			if c.config.Short.Enabled() {
				return naive.StartShortClient(c.ctx, c.config, c.logger)
			}
			if c.config.Sing.Enabled() {
				return naive.StartSingClient(c.ctx, c.config, c.logger)
			}
			if c.config.Xray.Enabled() {
				return naive.StartXrayClient(c.ctx, c.config, c.logger)
			}
			return naive.StartClient(c.ctx, c.config, c.logger)
		})
		if err != nil {
			return
		}
		defer helper.Close()
		if c.config.Sing.NativeUDP {
			defer c.startNativeUDP(helper.ProxyURL())()
		}
		proxy, err := network.ParseProxy(helper.ProxyURL())
		if err != nil {
			c.logger.Error("invalid managed transport proxy")
			return
		}
		outbound = &network.Outbound{Proxy: proxy}
	}
	if outbound.IsSet() {
		c.logger.Infof("reaching the tunnel server %s", outbound)
	}

	// One transport, or an ordered chain of them. With no fallbacks configured
	// the chain holds a single candidate and behaves exactly as the switch it
	// replaced: start it, wait for the context. With fallbacks it rotates past
	// a carrier that never comes up. See internal/tunnel/chain.
	ch := chain.New(string(c.config.Transport),
		config.FallbackNames(c.config.FallbackTransports),
		config.Dwell(c.config.FallbackDwell)).
		OnLog(func(m string) { c.logger.Info(m) })
	if !ch.Single() {
		c.logger.Infof("transport fallback chain: %v", ch.Candidates())
	}
	// sweep: the client tries each candidate for a fraction of the dwell so it
	// covers the whole list inside one server dwell, which is what makes the
	// two ends meet without negotiating.
	ch.Run(c.ctx, true, func(ctx context.Context, name string) chain.Attempt {
		r := c.startTransport(ctx, config.TransportType(name), endpoints, outbound)
		if r == nil {
			return chain.Attempt{}
		}
		at := chain.Attempt{Settled: r.Running}
		if wsMux, ok := r.(*transport.WsMuxTransport); ok && name == string(config.WSSMUX) && !ch.Single() {
			at.Settled = wsMux.DataReady
		}
		if workers, ok := r.(interface{ WaitStopped() }); ok {
			at.WaitStopped = workers.WaitStopped
		}
		return at
	})

	c.logger.Info("all workers stopped successfully")

	// suppress other logs
	c.logger.SetLevel(logrus.FatalLevel)
}
func (c *Client) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
}

// buildOutbound turns the client's configuration into the description the
// dialer wants. A configuration with none of it set yields nil, which is the
// ordinary "dial directly" case and costs nothing to carry.
func buildOutbound(cfg *config.ClientConfig) (*network.Outbound, error) {
	proxy, err := network.ParseProxy(cfg.Proxy)
	if err != nil {
		return nil, err
	}
	out := &network.Outbound{
		MPTCPRequired:    cfg.Transport == config.WSSMUXMPTCP || cfg.MPTCPRequired,
		MPTCPMinSubflows: cfg.MPTCPMinSubflows,
		MPTCP:            cfg.Transport == config.WSSMUXMPTCP || (cfg.MPTCP && cfg.Transport != config.MPTCPMUX),
		Proxy:            proxy,
		LocalAddr:        cfg.LocalAddr,
		Interface:        cfg.Interface,
		Mark:             cfg.SOMark,
	}
	if !out.IsSet() {
		return nil, nil
	}
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}

// startTransport launches one transport under ctx and returns it. Cancelling
// ctx tears it down; nothing else here reaches for c.ctx, so a chain can run
// several of these one after another in the same process.
func (c *Client) startTransport(ctx context.Context, tr config.TransportType, endpoints *network.Endpoints, outbound *network.Outbound) runner {
	// Reuse the WSSMux wire protocol only after buildOutbound has selected strict sockets.
	if tr == config.WSSMUXMPTCP {
		tr = config.WSSMUX
	}
	var probe func(context.Context, string, int) network.EndpointScore
	var dataOnly bool
	wss := &network.WSSClientOptions{
		CAFile: c.config.WSSCAFile, ServerName: c.config.WSSServerName,
		AllowLegacyServer: c.config.WSSAllowLegacyServer, HTTP11Only: c.config.WSSHTTP11Only,
		Routes: c.config.WSSMuxRoutes,
	}
	if c.config.HealthFailover && endpoints.Len() > 1 {
		switch tr {
		case config.WS, config.WSS, config.WSMUX, config.WSSMUX:
			dataOnly = true
			probe = network.WebSocketHealthProbe(outbound, c.config.EdgeIP, c.config.Token, tr, c.config.SimpleAuth, c.config.MSS, wss)
		default:
			if tcpPortTransport(tr) {
				probe = network.TCPHealthProbe(outbound, 2*time.Second)
			}
		}
	}
	start := func(r interface {
		runner
		Start()
	}) runner {
		var onSwitch func(string, string)
		if probe != nil && !dataOnly {
			onSwitch = healthReconnect(ctx, r)
		}
		endpoints.SetHealthRouting(ctx, probe, onSwitch, dataOnly)
		go r.Start()
		return r
	}
	switch tr {
	case config.TCP, config.TCPFWD, config.STEALTH, config.TLS, config.GRPC, config.SSH:
		fixedPool := c.config.Short.Enabled()
		for _, path := range c.config.Paths {
			fixedPool = fixedPool || path.Short.Enabled()
		}
		tcpConfig := &transport.TcpConfig{
			RemoteAddr:     c.config.RemoteAddr,
			Endpoints:      endpoints,
			Nodelay:        c.config.Nodelay,
			KeepAlive:      time.Duration(c.config.Keepalive) * time.Second,
			RetryInterval:  time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:    time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:   c.config.ConnectionPool,
			FixedPool:      fixedPool,
			Token:          c.config.Token,
			Sniffer:        c.config.Sniffer,
			SnifferLog:     c.config.SnifferLog,
			AggressivePool: c.config.AggressivePool,
			MSS:            c.config.MSS,
			SO_RCVBUF:      c.config.SO_RCVBUF,
			SO_SNDBUF:      c.config.SO_SNDBUF,
			Outbound:       outbound,
			// Stealth is the TCP transport with a Noise record layer over every
			// tunnel connection; everything else about it is identical.
			Stealth:       tr == config.STEALTH,
			TCPFWD:        tr == config.TCPFWD,
			ManagedHelper: c.config.Managed(),
		}
		if tr == config.TLS || tr == config.GRPC || tr == config.SSH {
			tcpConfig.Carrier = &carrier.Config{Mode: tr, Options: c.config.CarrierOptions}
		}
		tcpClient := transport.NewTCPClient(ctx, tcpConfig, c.logger)
		return start(tcpClient)

	case config.MPTCPMUX, config.TCPMUX, config.TCPFWDXMPP:
		tcpMuxConfig := &transport.TcpMuxConfig{
			RemoteAddr:       c.config.RemoteAddr,
			Endpoints:        endpoints,
			Nodelay:          c.config.Nodelay || tr == config.TCPFWDXMPP,
			TCPFWD:           tr == config.TCPFWDXMPP,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			MuxVersion:       c.config.MuxVersion,
			MaxFrameSize:     c.config.MaxFrameSize,
			MaxReceiveBuffer: c.config.MaxReceiveBuffer,
			MaxStreamBuffer:  c.config.MaxStreamBuffer,
			Sniffer:          c.config.Sniffer,
			SnifferLog:       c.config.SnifferLog,
			AggressivePool:   c.config.AggressivePool,
			MSS:              c.config.MSS,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			Outbound:         outbound,
		}
		if tr == config.MPTCPMUX {
			secure, err := mptcpmux.Client(c.config.RemoteAddr, c.config.ServerName, c.config.WSSCAFile, tcpMuxConfig.DialTimeOut)
			if err == nil {
				secure, err = mptcpmux.WithCongestion(secure, c.config.MPTCPCongestion)
			}
			if err != nil {
				c.logger.Errorf("mptcpmux: %v", err)
				return nil
			}
			var native network.Outbound
			if outbound != nil {
				native = *outbound
			}
			if native.Proxy != nil {
				c.logger.Error("mptcpmux requires a native socket")
				return nil
			}
			native.MPTCP = true
			native.StrictMPTCP = true
			tcpMuxConfig.Outbound = &native
			tcpMuxConfig.Secure = secure
			tcpMuxConfig.HalfClose = time.Duration(c.config.HalfCloseTimeout) * time.Second
			tcpMuxConfig.MaxSessions, err = mptcpmux.SessionLimit(c.config.WSMuxMaxSessions, c.config.EffectiveConnectionPool(), c.config.MaxReceiveBuffer, c.config.MPTCPReceiveBudget)
			if err != nil {
				c.logger.Error(err)
				return nil
			}
		}
		tcpMuxClient := transport.NewMuxClient(ctx, tcpMuxConfig, c.logger)
		return start(tcpMuxClient)

	case config.KCP, config.XDI, config.PCK, config.DNS:
		kcp := c.config.KCPConfig.WithDefaults()
		useICMP := tr == config.XDI
		kcpConfig := &transport.KcpConfig{
			RemoteAddr:       c.config.RemoteAddr,
			Endpoints:        endpoints,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			MuxVersion:       c.config.MuxVersion,
			MaxFrameSize:     c.config.MaxFrameSize,
			MaxReceiveBuffer: c.config.MaxReceiveBuffer,
			MaxStreamBuffer:  c.config.MaxStreamBuffer,
			Sniffer:          c.config.Sniffer,
			SnifferLog:       c.config.SnifferLog,
			AggressivePool:   c.config.AggressivePool,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MTU:              kcp.MTU,
			Interval:         kcp.Interval,
			Resend:           kcp.Resend,
			NoDelay:          kcp.NoDelay,
			NoCongestion:     kcp.NoCongestion,
			SndWnd:           kcp.SndWnd,
			RcvWnd:           kcp.RcvWnd,
			AckNoDelay:       kcp.AckNoDelay,
			DataShards:       kcp.DataShards,
			ParityShards:     kcp.ParityShards,
			UseICMP:          useICMP,
			UseDNS:           tr == config.DNS,
			UsePck:           tr == config.PCK,
			PckInterface:     c.config.PckInterface,
			PckGatewayMAC:    c.config.PckGatewayMAC,
			PckFlags:         c.config.PckFlags,
		}
		kcpClient := transport.NewKcpClient(ctx, kcpConfig, c.logger)
		return start(kcpClient)

	case config.QUIC:
		quicConfig := &transport.QuicConfig{
			RemoteAddr:     c.config.RemoteAddr,
			Endpoints:      endpoints,
			KeepAlive:      time.Duration(c.config.Keepalive) * time.Second,
			RetryInterval:  time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:    time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:   c.config.ConnectionPool,
			Token:          c.config.Token,
			Sniffer:        c.config.Sniffer,
			SnifferLog:     c.config.SnifferLog,
			AggressivePool: c.config.AggressivePool,
			SO_RCVBUF:      c.config.SO_RCVBUF,
			SO_SNDBUF:      c.config.SO_SNDBUF,
		}
		quicClient := transport.NewQuicClient(ctx, quicConfig, c.logger)
		return start(quicClient)

	case config.WS, config.WSS:
		WsConfig := &transport.WsConfig{
			RemoteAddr:     c.config.RemoteAddr,
			Endpoints:      endpoints,
			Nodelay:        c.config.Nodelay,
			KeepAlive:      time.Duration(c.config.Keepalive) * time.Second,
			RetryInterval:  time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:    time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:   c.config.ConnectionPool,
			Token:          c.config.Token,
			Sniffer:        c.config.Sniffer,
			SnifferLog:     c.config.SnifferLog,
			Mode:           tr,
			SimpleAuth:     c.config.SimpleAuth,
			WSS:            wss,
			AggressivePool: c.config.AggressivePool,
			EdgeIP:         c.config.EdgeIP,
			MSS:            c.config.MSS,
			Outbound:       outbound,
		}
		WsClient := transport.NewWSClient(ctx, WsConfig, c.logger)
		return start(WsClient)

	case config.WSMUX, config.WSSMUX:
		wsMuxConfig := &transport.WsMuxConfig{
			RemoteAddr:       c.config.RemoteAddr,
			Endpoints:        endpoints,
			Nodelay:          c.config.Nodelay,
			KeepAlive:        time.Duration(c.config.Keepalive) * time.Second,
			RetryInterval:    time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:      time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:     c.config.ConnectionPool,
			Token:            c.config.Token,
			MuxVersion:       c.config.MuxVersion,
			MaxFrameSize:     c.config.MaxFrameSize,
			MaxReceiveBuffer: c.config.MaxReceiveBuffer,
			MaxStreamBuffer:  c.config.MaxStreamBuffer,
			HalfClose:        time.Duration(c.config.HalfCloseTimeout) * time.Second,
			Sniffer:          c.config.Sniffer,
			SnifferLog:       c.config.SnifferLog,
			Mode:             tr,
			SimpleAuth:       c.config.SimpleAuth,
			WSS:              wss,
			MaxSessions:      c.config.WSMuxMaxSessions,
			AggressivePool:   c.config.AggressivePool,
			EdgeIP:           c.config.EdgeIP,
			SO_RCVBUF:        c.config.SO_RCVBUF,
			SO_SNDBUF:        c.config.SO_SNDBUF,
			MSS:              c.config.MSS,
			Outbound:         outbound,
		}
		wsMuxClient := transport.NewWSMuxClient(ctx, wsMuxConfig, c.logger)
		return start(wsMuxClient)

	case config.UDP:
		udpConfig := &transport.UdpConfig{
			RemoteAddr:     c.config.RemoteAddr,
			Endpoints:      endpoints,
			RetryInterval:  time.Duration(c.config.RetryInterval) * time.Second,
			DialTimeOut:    time.Duration(c.config.DialTimeout) * time.Second,
			ConnPoolSize:   c.config.ConnectionPool,
			Token:          c.config.Token,
			Sniffer:        c.config.Sniffer,
			SnifferLog:     c.config.SnifferLog,
			AggressivePool: c.config.AggressivePool,
			SO_RCVBUF:      c.config.SO_RCVBUF,
			SO_SNDBUF:      c.config.SO_SNDBUF,
		}
		udpClient := transport.NewUDPClient(ctx, udpConfig, c.logger)
		return start(udpClient)

	default:
		c.logger.Fatal("invalid transport type: ", tr)
		return nil
	}
}

// tcpPortTransport reports whether a transport's tunnel port is TCP, so a
// connection to it says whether it answers.
func tcpPortTransport(tr config.TransportType) bool {
	return config.HasTCPControl(tr)
}
