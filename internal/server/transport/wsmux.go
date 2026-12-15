package transport

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/config" // for mode
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/traffic"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

// wsMuxGen is the state of a single run of the transport: the context that ends
// when the run does, and the channels its goroutines pass work over. Restart
// builds a fresh set for the next run, so carrying them here keeps a goroutine
// that outlives its run from reaching into the run that replaced it.
type wsMuxGen struct {
	idleTraffic       muxIdleTraffic
	drain             *wsMuxDrain
	queueTimeouts     atomic.Uint64
	openRetries       atomic.Uint64
	admissionRejected atomic.Uint64
	admissionSlots    chan struct{}
	ctx               context.Context
	tunnelChannel     chan pooledMuxSession
	localChannel      *muxLocalQueue
	reqNewConnChan    chan struct{}
	capacityRequests  *wssMuxCapacityQueue
	usageMonitor      *traffic.Usage
	confirmSlots      chan struct{}
	// seat holds the client this generation serves, and serving starts what
	// outlives any one client — once, whichever claim comes first. See
	// clientSeat.
	seat    clientSeat
	serving sync.Once
	// carrierRepairs belongs to the current WSSMux seat. Access it under the seat lock.
	carrierRepairs *wssMuxCapacityQueue
	// replayDemand marks a vacated seat without a carrier to replay user
	// demand after cleanup. Access it under the seat lock.
	replayDemand bool
}

type WsMuxTransport struct {
	// The generations of this transport and what outlives them: see
	// lifecycle.go.
	lifecycle

	config         *WsMuxConfig
	smuxConfig     *smux.Config
	controlChannel wsControl
	streamCounter  int32
	sessionCounter int32
	dataCarriers   map[*smux.Session]context.Context // relay-owned carriers, guarded by counterMutex
	limits         *limiter
	tracePort      int
}

type WsMuxConfig struct {
	MPTCPRequired    bool
	MPTCPMinSubflows int
	BindAddr         string
	Token            string
	SimpleAuth       bool
	SnifferLog       string
	TLSCertFile      string // Path to the TLS certificate file
	TLSKeyFile       string // Path to the TLS key file
	ACMEDomain       string // non-empty switches to Let's Encrypt for this domain
	ACMEEmail        string
	ACMECacheDir     string
	Ports            []string
	AcceptUDP        bool
	Nodelay          bool
	Sniffer          bool
	KeepAlive        time.Duration
	Heartbeat        time.Duration // in seconds
	ChannelSize      int
	MuxCon           int
	MaxSessions      int
	MuxVersion       int
	MaxFrameSize     int
	MaxReceiveBuffer int
	MaxStreamBuffer  int
	HalfClose        time.Duration
	Mode             config.TransportType // ws or wss
	ProxyProtocol    bool
	SO_RCVBUF        int
	SO_SNDBUF        int
	// MSS caps the largest TCP segment the accepted tunnel connections send.
	// Zero leaves it to the kernel, which is the default; it is set where the
	// path silently drops full-sized packets. See manage.SetMSS.
	MSS int
	// MaxConnections caps simultaneous forwarded connections (0 = unlimited).
	MaxConnections int
	// BandwidthMbps caps total tunnel throughput (0 = unlimited).
	BandwidthMbps int
}

func NewWSMuxServer(parentCtx context.Context, cfg *WsMuxConfig, logger *logrus.Logger) *WsMuxTransport {
	// Initialize the TcpTransport struct
	server := &WsMuxTransport{
		smuxConfig: network.WSMuxSessionConfig(cfg.MuxVersion, network.MuxSettings{
			MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
		}, cfg.Mode == config.WSSMUX),
		config: cfg,
		lifecycle: lifecycle{
			parentctx: parentCtx,
			logger:    logger,
			usage:     usageSpec{snifferLog: cfg.SnifferLog, sniffer: cfg.Sniffer},
		},
		streamCounter:  0,
		sessionCounter: 0,
		limits:         newLimiter(Limits{MaxConnections: cfg.MaxConnections, BandwidthMbps: cfg.BandwidthMbps}),
	}
	if cfg.Mode == config.WSSMUX {
		if port, err := strconv.ParseUint(os.Getenv("BP_WSSMUX_TRACE_PORT"), 10, 16); err == nil {
			server.tracePort = int(port)
		}
	}

	// The first run is installed the same way every later one is, so there is
	// only one path that ever writes it.
	server.firstGeneration()

	return server
}

// Start brings up the first run. Every later one comes from Restart, which
// builds its own generation and hands it straight to start — so the fields read
// here are written once, by the constructor, before any other goroutine exists.
func (s *WsMuxTransport) Start() {
	s.start(s.newGen(s.run.context()))
}

// DataReady reports whether the control channel has a usable admitted carrier.
// The transport fallback chain uses it for WSSMux.
func (s *WsMuxTransport) DataReady() bool {
	if s.config.Mode != config.WSSMUX {
		return s.Running() && atomic.LoadInt32(&s.sessionCounter) > 0
	}
	if !s.Running() {
		return false
	}
	s.counterMutex.Lock()
	defer s.counterMutex.Unlock()
	for session, owner := range s.dataCarriers {
		if owner.Err() == nil && !session.IsClosed() {
			return true
		}
	}
	return false
}

// start runs one generation of the transport. Everything it needs is in g:
// nothing in here reaches back for a field that the next Restart is entitled to
// replace while this run is still using it.
func (s *WsMuxTransport) start(g *wsMuxGen) {
	if !s.run.updateCurrent(g.ctx, func() {
		s.status.set(fmt.Sprintf("Disconnected (%s)", s.config.Mode))
	}) {
		return
	}
	go sweepTunnelConns(g.ctx, g.tunnelChannel)
	go s.tunnelListener(g)
}

func (s *WsMuxTransport) Restart() {
	s.restart(s.controlChannel.Close, s.startAfterRestart)
}

func (s *WsMuxTransport) startAfterRestart(ctx context.Context) {
	s.controlChannel.Clear()
	s.counterMutex.Lock()
	atomic.StoreInt32(&s.streamCounter, 0)
	atomic.StoreInt32(&s.sessionCounter, 0)
	s.counterMutex.Unlock()
	go s.start(s.newGen(ctx))
}

// newGen builds one generation's channels and usage monitor.
func (s *WsMuxTransport) newGen(ctx context.Context) *wsMuxGen {
	queue := newBalancedMuxLocalQueue(s.config.ChannelSize)
	queue.rankRTT = s.config.Mode == config.WSSMUX && os.Getenv("BP_WSSMUX_RTT_PREFERENCE") == "1"
	queue.tracePort = s.tracePort
	queue.traceStages = queue.tracePort != 0 && os.Getenv("BP_WSSMUX_TRACE_STAGES") != "0"
	if queue.traceStages {
		queue.traceCarriers = make(map[*muxQueueWaiter]struct{})
	}
	queue.retrySlowOpen = s.config.Mode == config.WSSMUX
	var drainPath string
	var capacityRequests *wssMuxCapacityQueue
	if s.config.Mode == config.WSSMUX {
		capacityRequests = newWSSMuxCapacityQueue(s.config.ChannelSize)
		if port := os.Getenv("BP_WSSMUX_INTERACTIVE_PORT"); port != "" {
			number, err := strconv.Atoi(port)
			if err != nil || number < 1 || number > 65535 {
				s.logger.Warn("ignoring invalid BP_WSSMUX_INTERACTIVE_PORT")
			} else {
				queue.interactive = &muxInteractiveQueue{port: number}
				queue.limit = max(2, queue.limit) // one waiting user per class at the minimum
			}
		}
		queue.nextRank = make(chan struct{}, 1)
		go queue.rankReadyCarriers(ctx)
		drainPath = os.Getenv("BP_WSSMUX_DRAIN_PEERS")
	}
	var slots chan struct{}
	if s.config.Mode == config.WSSMUX && s.config.MaxSessions > 0 {
		slots = make(chan struct{}, s.config.MaxSessions)
	}
	g := &wsMuxGen{
		admissionSlots:   slots,
		ctx:              ctx,
		tunnelChannel:    make(chan pooledMuxSession, s.config.ChannelSize),
		localChannel:     queue,
		reqNewConnChan:   make(chan struct{}, s.config.ChannelSize),
		capacityRequests: capacityRequests,
		usageMonitor:     s.usageMonitor(ctx),
	}
	if drainPath != "" {
		g.drain = &wsMuxDrain{
			liveByPeer: make(map[netip.AddrPort]int32),
			wakeup:     make(chan struct{}, 1),
		}
		if peers, ok := readWSMuxDrain(drainPath, s.logger); ok {
			g.drain.store(peers)
		}
		go s.reconcileDrainCapacity(g)
		go g.drain.watch(ctx, drainPath, s.logger, func(peers map[netip.AddrPort]struct{}) {
			s.applyDrain(g, peers)
		})
	}
	if s.config.Mode == config.WSSMUX {
		g.confirmSlots = make(chan struct{}, max(s.config.ChannelSize, 1))
		metrics.RegisterWSMuxAdmission(ctx, func() metrics.WSMuxAdmissionStats {
			return metrics.WSMuxAdmissionStats{
				Carriers: int(atomic.LoadInt32(&s.sessionCounter)), QueueTimeouts: g.queueTimeouts.Load(),
				OpenRetries: g.openRetries.Load(), Rejected: g.admissionRejected.Load(),
				MaxCarriers: cap(g.admissionSlots), Reserved: len(g.admissionSlots),
				Queue: queue.wssMuxStats(),
			}
		})
	}
	return g
}

func (q *muxLocalQueue) wssMuxStats() *metrics.WSMuxQueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := &metrics.WSMuxQueueStats{Waiting: q.depth(), Limit: q.limit, Rejected: q.capacityRejected}
	if q.interactive != nil {
		stats.InteractiveWaiting = q.interactive.entries.Len()
	}
	for _, waiter := range q.readyWaiters {
		if waiter != q.selected && !waiter.unavailable() {
			stats.ReadyCarriers++
		}
	}
	return stats
}

// control is this generation's control loop, bound to the control channel
// the generation was started with. See controlLoop.
func (s *WsMuxTransport) control(g *wsMuxGen, ctx context.Context, lost func()) controlLoop {
	return controlLoop{
		ctx:           ctx,
		link:          controlwire.WS(s.controlChannel.Get()),
		beat:          s.config.Heartbeat,
		readTimeout:   3 * maxLivenessBeat,
		requests:      g.reqNewConnChan,
		timedRequests: g.capacityRequests,
		log:           s.logger,
		restart:       lost,
		deferCapacity: func(deadline int64) bool {
			if g.admissionSlots == nil || len(g.admissionSlots) < cap(g.admissionSlots) {
				return false
			}
			if deadline > 0 {
				s.retryCapacityRequest(g, deadline)
			}
			return true
		},
		retryTimedRequest: func(deadline int64) {
			s.retryCapacityRequest(g, deadline)
		},
	}
}

// seatClient makes conn this generation's client, in place of whoever was.
func (s *WsMuxTransport) seatClient(g *wsMuxGen, conn *websocket.Conn) bool {
	var carrierRepairs *wssMuxCapacityQueue
	var replayDemand, installed bool
	accepted := g.seat.sit(g.ctx,
		func() { s.vacate(g) },
		func() {
			if s.config.Mode == config.WSSMUX {
				carrierRepairs = newWSSMuxCarrierRepairs()
			}
			replayDemand, g.replayDemand = g.replayDemand, false
			g.carrierRepairs = carrierRepairs
			addr := conn.RemoteAddr().String()
			installed = s.run.updateCurrent(g.ctx, func() {
				s.controlChannel.Set(conn)
				metrics.ReportPeer(addr)
				s.status.set(fmt.Sprintf("Connected (%s)", s.config.Mode))
			})
			if installed {
				s.warnRivalry(addr)
				s.logger.Info("control channel established successfully")
			}
		},
		func(ctx context.Context, lost func()) {
			if !installed {
				lost()
				return
			}
			loop := s.control(g, ctx, lost)
			// Bind to this claim even if its goroutine starts after replacement.
			loop.link = controlwire.WS(conn)
			loop.carrierRepairs = carrierRepairs
			if replayDemand {
				if created := g.localChannel.latestQueuedAdmission(); created != 0 {
					loop.initialCapacityDeadline = created + pairingTimeout.Milliseconds()
				}
			}
			loop.run()
		})
	if !accepted || !installed {
		// HTTP no longer owns a hijacked socket. Shutdown may have raced
		// the handler's earlier check, leaving no control loop to close it.
		conn.Close()
	}
	return accepted && installed
}

// vacate empties the seat: the client's channel is closed and forgotten, and
// the mux sessions it opened that wait in the pool are dropped. The listener
// and the forwarded ports stay up for the next client.
func (s *WsMuxTransport) vacate(g *wsMuxGen) {
	g.carrierRepairs = nil
	// The seat already canceled this owner. Detach only its generation's
	// socket, then close it outside the generation lock.
	var control *websocket.Conn
	s.run.updateCurrent(g.ctx, func() {
		control = s.controlChannel.Get()
		s.controlChannel.Clear()
	})
	if control != nil {
		if s.config.Mode == config.WSSMUX {
			go control.Close()
		} else {
			control.Close()
		}
	}
	if s.config.Mode == config.WSSMUX && len(g.admissionSlots) == 0 &&
		len(g.tunnelChannel) == 0 && atomic.LoadInt32(&s.sessionCounter) == 0 {
		// The old control peer can have received a capacity request
		// without opening a carrier that would replay it on close.
		g.replayDemand = true
	}
	drainTunnelConns(g.tunnelChannel)
	s.run.updateCurrent(g.ctx, func() {
		s.status.set(fmt.Sprintf("Disconnected (%s)", s.config.Mode))
		metrics.ClearPeer()
	})
}

func (g *wsMuxGen) rejectAdmission(w http.ResponseWriter) {
	g.admissionRejected.Add(1)
	w.Header().Set(network.WSMuxCapacityHeader, "exhausted")
	http.Error(w, "websocket mux capacity exhausted", http.StatusServiceUnavailable)
}

func (s *WsMuxTransport) tunnelHTTPServer(g *wsMuxGen) *http.Server {
	upgrader := websocket.Upgrader{
		Subprotocols:     []string{network.WSMuxBinaryProtocol},
		ReadBufferSize:   wsReadBufferSize,
		WriteBufferSize:  wsWriteBufferSize,
		WriteBufferPool:  wsWriteBuffers,
		HandshakeTimeout: 45 * time.Second,
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	// The decoy's identity is derived once here rather than per request: it is
	// fixed for the life of this server, and hashing the token on every probe
	// would be work an attacker could ask for.
	decoy := newDecoyProfile(s.config.Token)

	// Inspect authenticated upgrades before hijacking. The wait belongs to
	// this request and never stalls the listener or another peer.
	type admissionSocket struct{}
	var remember func(context.Context, net.Conn) context.Context
	if s.config.MPTCPRequired && s.config.MPTCPMinSubflows > 1 {
		remember = func(ctx context.Context, c net.Conn) context.Context {
			return context.WithValue(ctx, admissionSocket{}, c)
		}
	}
	return &http.Server{
		ConnContext: remember,
		Addr:        s.config.BindAddr,
		// Bound idle public HTTP keepalives. Hijacked WebSocket tunnels are
		// no longer managed by http.Server, so their lifetime is unchanged.
		IdleTimeout:       75 * time.Second,
		ReadHeaderTimeout: tunnelHeaderTimeout,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.logger.Tracef("received http request from %s", r.RemoteAddr)

			// Only a genuine tunnel connection (websocket upgrade, tunnel path,
			// valid credential) is served as a tunnel. Everything else — a
			// browser, a scanner, a probe with the wrong token — gets the decoy
			// website, so on 443 this looks like an ordinary HTTPS site rather
			// than a tunnel that answers with 401.
			if !isTunnelRequest(r, s.config.Token, s.config.SimpleAuth) {
				decoy.serve(w, r)
				return
			}

			if remember != nil {
				c, _ := r.Context().Value(admissionSocket{}).(net.Conn)
				ctx, cancel := context.WithCancel(r.Context())
				stop := context.AfterFunc(g.ctx, cancel)
				err := network.WaitMPTCPSubflows(ctx, c, s.config.MPTCPMinSubflows)
				stop()
				cancel()
				if err != nil {
					s.logger.Debugf("MPTCP admission failed: %v", err)
					http.Error(w, "carrier unavailable", http.StatusServiceUnavailable)
					return
				}
			}
			response := serverProof(r, s.config.Token, s.config.SimpleAuth)
			if r.URL.Path == network.WSProbePath {
				if s.config.Mode == config.WSSMUX {
					var detach func()
					w, detach = network.WSMuxResponseUntil(w, g.ctx)
					defer detach()
				}
				serveWSProbe(w, r, &upgrader, response)
				return
			}
			var owner context.Context
			var admissionReleased chan struct{}
			var onDiscard func()
			queued := false
			if r.URL.Path != "/channel" {
				owner = g.seat.client()
				if s.config.Mode == config.WSSMUX {
					onDiscard = func() {
						// Drain reconciliation already handles bounded,
						// same-owner releases. A discard can hold the seat
						// lock, so wait for any release separately.
						if g.ctx.Err() == nil && (owner.Err() != nil || g.drain == nil || admissionReleased == nil) {
							go s.retryQueuedDemandAfterRelease(g, owner, admissionReleased)
						}
					}
				}
			}
			version, floor := s.smuxConfig.Version, 0
			confirmAdmission := false
			localIdle := false
			if r.URL.Path != "/channel" {
				var err error
				version, floor, err = network.SelectWSMux(r.Header, s.config.MuxVersion)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if r.Header.Get(network.WSMuxOfferHeader) != "" {
					if response == nil {
						response = make(http.Header)
					}
					response.Set(network.WSMuxVersionHeader, strconv.Itoa(version))
					confirmAdmission = s.config.Mode == config.WSSMUX &&
						r.Header.Get(network.WSMuxAdmissionHeader) == "1" &&
						slices.Contains(websocket.Subprotocols(r), network.WSMuxBinaryProtocol)
					if confirmAdmission {
						response.Set(network.WSMuxAdmissionHeader, "1")
					}
					if floor > 0 {
						response.Set(network.WSMuxPoolHeader, strconv.Itoa(floor))
						localIdle = s.config.Mode == config.WSSMUX && r.Header.Get(network.WSMuxIdleHeader) == "1"
						if localIdle {
							response.Set(network.WSMuxIdleHeader, "1")
						}
					}
				}
			}
			// A pending acknowledgement leaves the ready queue so other
			// carriers can pass it. Bound those handshakes separately.
			if s.config.Mode == config.WSSMUX && owner != nil && owner.Err() != nil {
				g.admissionRejected.Add(1)
				http.Error(w, "websocket mux control channel is not ready", http.StatusServiceUnavailable)
				return
			}
			if confirmAdmission {
				select {
				case g.confirmSlots <- struct{}{}:
					defer func() { <-g.confirmSlots }()
				default:
					g.rejectAdmission(w)
					return
				}
			}
			// A bounded server reserves capacity before accepting the HTTP
			// upgrade. A successfully started session releases the reservation
			// after closing its wire.
			var release func()
			handedOff := false
			if slots := g.admissionSlots; slots != nil && strings.HasPrefix(r.URL.Path, "/tunnel") {
				select {
				case slots <- struct{}{}:
					if s.config.Mode == config.WSSMUX {
						admissionReleased = make(chan struct{})
					}
					release = func() { g.releaseAdmissionSlot(admissionReleased) }
					defer func() {
						if !handedOff {
							release()
						}
					}()
				default:
					g.rejectAdmission(w)
					return
				}
			}
			if onDiscard != nil {
				defer func() {
					// Failed upgrades never reach a queue entry or worker.
					if !queued {
						onDiscard()
					}
				}()
			}
			upgradeResponse := network.WSMuxResponse(w)
			if s.config.Mode == config.WSSMUX {
				// HTTP stops tracking the socket at hijack. A control claim
				// belongs to the generation until installed. Data upgrades
				// also end when the current control owner is replaced.
				upgradeOwner := owner
				if upgradeOwner == nil {
					upgradeOwner = g.ctx
				}
				var detach func()
				upgradeResponse, detach = network.WSMuxResponseUntil(w, upgradeOwner)
				defer detach()
			}
			conn, err := upgrader.Upgrade(upgradeResponse, r, response)
			if err != nil {
				s.logger.Errorf("failed to upgrade connection from %s: %v", r.RemoteAddr, err)
				return
			}

			if r.URL.Path == "/channel" {
				if endedClaim(g.ctx, conn) {
					return
				}
				// A claim while a client is seated is that client re-dialing: it
				// takes the seat in place, and the ports and their users stay
				// up. It used to close both and rebuild the whole run. See
				// clientSeat.
				if g.seat.serving() {
					s.logger.Warn("a new control channel claim arrived; adopting the new client in place")
				}
				if !s.seatClient(g, conn) {
					return
				}
				g.serving.Do(func() { s.serveGeneration(s.forwarder(g), func() { s.handleLoop(g) }) })

			} else if strings.HasPrefix(r.URL.Path, "/tunnel") {
				cfg := *s.smuxConfig
				cfg.Version = version
				var wire net.Conn
				var confirm func(bool) bool
				var confirmation chan bool
				switch {
				case confirmAdmission:
					wire, confirm = network.WSMuxAdmissionStream(conn)
					confirmation = make(chan bool, 1)
				case s.config.Mode == config.WSSMUX:
					wire = network.WSMuxAnnouncementStream(conn)
				default:
					wire = network.WSMuxStream(conn)
				}
				var carrier net.Conn
				if s.config.Mode == config.WSSMUX {
					carrier = conn.NetConn()
				}
				var muxProgress *network.MuxWriteProgress
				if s.config.HalfClose > 0 {
					muxProgress = new(network.MuxWriteProgress)
				}
				if s.config.MPTCPRequired && s.config.Mode == config.WSSMUX {
					network.EnableHybridBatching(&cfg, wire)
				}
				session, err := network.NewWatchedWSMuxSession(wire, carrier, &cfg, smux.Client, release, muxProgress)
				if err != nil {
					s.logger.Errorf("failed to create MUX session for connection %s: %v", conn.RemoteAddr().String(), err)
					if confirm != nil {
						_ = confirm(false)
					}
					conn.Close()
					return
				}
				handedOff = true
				var traceCarrier net.Conn
				if s.tracePort != 0 {
					traceCarrier = conn.NetConn()
				}
				var drainPeer netip.AddrPort
				var draining func() bool
				if g.drain != nil {
					drainPeer, _ = netip.ParseAddrPort(conn.RemoteAddr().String())
					draining = func() bool { return g.drain.marked(drainPeer) }
					s.logger.Debugf("WSSMux data carrier peer %s", conn.RemoteAddr())
				}
				var pressure func() int
				var rtt func(time.Time) time.Duration
				if s.config.Mode == config.WSSMUX && s.config.MPTCPRequired {
					pressure, rtt = network.HybridPressure(conn.NetConn(), g.localChannel.rankRTT)
				} else if g.localChannel.rankRTT {
					pressure, rtt = network.WSMuxPressureWithRTT(conn.NetConn())
				} else {
					pressure = network.WSMuxPressure(conn.NetConn())
				}
				queueFull := false
				accepted := g.seat.admitFor(g.ctx, owner, func(ctx context.Context) bool {
					enqueued := tryEnqueueMuxEntry(g.tunnelChannel, pooledMuxSession{
						Session: session, owner: ctx, idleFloor: floor, localIdle: localIdle,
						confirmation: confirmation,
						muxVersion:   version,
						muxProgress:  muxProgress,
						pressure:     pressure,
						rtt:          rtt,
						bulk:         network.WSMuxRecentBulk(wire),
						draining:     draining,
						drainPeer:    drainPeer,
						traceCarrier: traceCarrier,

						admissionReleased: admissionReleased,
						onDiscard:         onDiscard,
					})
					queueFull = !enqueued && ctx.Err() == nil
					return enqueued
				})
				queued = accepted
				if confirm != nil {
					if queueFull {
						_ = network.RejectWSMuxAdmissionCapacity(conn)
					}
					sent := confirm(accepted)
					if accepted {
						confirmation <- sent
						if !sent {
							session.Close()
						}
					}
				}
				if !accepted {
					g.admissionRejected.Add(1)
					s.logger.Debugf("websocket mux pool is full or its client changed, closing connection from %s", conn.RemoteAddr().String())
					session.Close()
				}
			}
		}),
	}
}

func (s *WsMuxTransport) listenTunnel() (net.Listener, error) {
	cfg := s.config
	// Bind before serving so the WebSocket listener applies TCP options
	// before Accept and accepted HTTP, TLS and upgrade sockets inherit them.
	l, err := network.ListenWithBuffers("tcp", cfg.BindAddr, cfg.SO_RCVBUF, cfg.SO_SNDBUF, cfg.MSS, cfg.KeepAlive, !cfg.Nodelay, cfg.MPTCPRequired)
	if err == nil && !cfg.MPTCPRequired && cfg.Mode == config.WSSMUX {
		return network.WSSMuxLANListenerWithBuffer(l, cfg.SO_SNDBUF), nil
	}
	if err != nil || !cfg.MPTCPRequired {
		return l, err
	}
	verified, err := network.RequireMPTCP(l)
	if err != nil || cfg.Mode != config.WSSMUX {
		return verified, err
	}
	return network.HybridRecordListener{Listener: verified}, nil
}

func (s *WsMuxTransport) tunnelListener(g *wsMuxGen) {
	// Counted while this goroutine holds a listener, so Start can wait for the
	// port rather than sleeping and hoping. See listeners.go.
	if !s.listeners.hold(g.ctx) {
		return
	}
	defer s.listeners.release()

	server := s.tunnelHTTPServer(g)
	// The tunnel's own port: retried rather than fatal. See bindfail.go.
	ln, ok := bindTunnelPort(g.ctx, s.logger, server.Addr, s.listenTunnel)
	if !ok {
		return
	}
	defer ln.Close()

	if s.config.Mode != config.WSMUX {
		// Fail configuration errors before serving. Retrying a missing PEM
		// file would hide the operator action required to repair this setup.
		tlsCfg, err := network.ServerTLSConfig(s.tlsSettings(), s.logger.Warnf)
		if err != nil {
			s.logger.Errorf("%s on %s cannot start: its TLS certificate could not be set up: %v", s.config.Mode, server.Addr, err)
			return
		}
		server.TLSConfig = tlsCfg
	}
	s.serveWebSocketListener(g.ctx, server, ln, s.config.Mode, &s.controlChannel, s.startAfterRestart)
}

func (s *WsMuxTransport) handleLoop(g *wsMuxGen) {
	for {
		select {
		case <-g.ctx.Done():
			return

		case session := <-g.tunnelChannel:
			if session.confirmation != nil {
				select {
				case sent := <-session.confirmation:
					if !sent {
						session.Close()
						continue
					}
				default:
					// Keep the pool free to pick up other carriers.
					go awaitWSMuxCarrierConfirmation(g.ctx, session, func() {
						s.startCarrier(g, session)
					})
					continue
				}
			}
			s.startCarrier(g, session)
		}
	}
}

func (s *WsMuxTransport) startCarrier(g *wsMuxGen, session pooledMuxSession) {
	if session.owner.Err() != nil || !session.claimForRelay() || !s.countCarrier(g, session.drainPeer, 1) {
		session.Close()
		return
	}

	loop := s.session(g, session.owner)
	loop.muxVersion = session.muxVersion
	loop.muxProgress = session.muxProgress
	loop.pressure = session.pressure
	loop.rtt = session.rtt
	loop.bulk = session.bulk
	loop.draining = session.draining
	loop.traceCarrier = session.traceCarrier
	loop.admissionReleased = session.admissionReleased
	// A dequeued carrier can already be closing. It still represents
	// an accepted upgrade and must be replaced if users are waiting.
	loop.repairPendingOnLoss = s.config.Mode == config.WSSMUX
	if session.idleFloor > 0 {
		loop.idleTimeout = 60 * time.Second
		loop.idleRetire = func() bool {
			return s.retireIdleCarrier(g, session)
		}
	}
	if g.drain != nil {
		loop.releaseSessionCount = func() { s.countCarrier(g, session.drainPeer, -1) }
	}
	if s.config.Mode != config.WSSMUX {
		go loop.run(session.Session)
		return
	}
	s.counterMutex.Lock()
	if s.dataCarriers == nil {
		s.dataCarriers = make(map[*smux.Session]context.Context)
	}
	s.dataCarriers[session.Session] = session.owner
	s.counterMutex.Unlock()
	go func() {
		loop.run(session.Session)
		s.counterMutex.Lock()
		delete(s.dataCarriers, session.Session)
		s.counterMutex.Unlock()
	}()
}

func (s *WsMuxTransport) countCarrier(g *wsMuxGen, peer netip.AddrPort, delta int32) bool {
	s.counterMutex.Lock()
	defer s.counterMutex.Unlock()
	if g.ctx.Err() != nil {
		return false
	}
	atomic.AddInt32(&s.sessionCounter, delta)
	if g.drain != nil {
		g.drain.countCarrier(peer, delta)
		if delta < 0 || g.drain.marked(peer) {
			g.notifyDrainCapacity()
		}
	}
	return true
}

func awaitWSMuxCarrierConfirmation(gen context.Context, session pooledMuxSession, start func()) {
	select {
	case sent := <-session.confirmation:
		if sent {
			// A confirmed carrier can close before startup. The worker
			// still accounts for the lost capacity.
			start()
			return
		}
	case <-session.owner.Done():
	case <-gen.Done():
	}
	session.Close()
}

func (s *WsMuxTransport) retireIdleCarrier(g *wsMuxGen, session pooledMuxSession) bool {
	if !session.localIdle {
		in, out := metrics.Traffic()
		if !g.idleTraffic.quiet(time.Now(), in, out) {
			return false
		}
	}
	if s.config.Mode == config.WSSMUX {
		// Commit retirement and observe both user queues under one lock.
		// Otherwise a forwarder can enqueue between the empty check and
		// the carrier count update.
		queue := g.localChannel
		queue.mu.Lock()
		defer queue.mu.Unlock()
		if queue.depth() != 0 {
			return false
		}
	}
	s.counterMutex.Lock()
	defer s.counterMutex.Unlock()
	if !s.retireIdleSessionLocked(g.ctx, session.owner, &s.sessionCounter, session.idleFloor) {
		return false
	}
	if g.drain != nil {
		g.drain.countCarrier(session.drainPeer, -1)
	}
	return true
}

// tlsSettings describes how this listener should obtain its certificate:
// Let's Encrypt when a domain is configured, otherwise the PEM pair on disk.
func (s *WsMuxTransport) tlsSettings() network.TLSSettings {
	return network.TLSSettings{
		CertFile:     s.config.TLSCertFile,
		KeyFile:      s.config.TLSKeyFile,
		ACMEDomain:   s.config.ACMEDomain,
		ACMEEmail:    s.config.ACMEEmail,
		ACMECacheDir: s.config.ACMECacheDir,
		// Only used when no certificate was configured at all, and cosmetic
		// even then — but a generated certificate that names the address it is
		// served from reads as a certificate rather than as a mistake.
		SelfSignedHost: certHost(s.config.BindAddr),
	}
}

// session binds this transport's channels, counters and settings to the shared
// loop. It is the whole of what is transport-specific about running a session.
// Its context is the seated client's, so the session ends with the client that
// opened it rather than with the generation — which now outlives its clients.
func (s *WsMuxTransport) session(g *wsMuxGen, owner context.Context) muxSession {
	frameSize := 0
	requests := g.reqNewConnChan
	var carrierRepairs *wssMuxCapacityQueue
	var retryAfterOwnerLoss func(<-chan struct{})
	if s.config.Mode == config.WSSMUX {
		frameSize = s.smuxConfig.MaxFrameSize
		retryAfterOwnerLoss = func(released <-chan struct{}) {
			s.retryQueuedDemandAfterRelease(g, owner, released)
		}
		requests = nil
		if owner != g.ctx {
			g.seat.admitFor(g.ctx, owner, func(context.Context) bool {
				carrierRepairs = g.carrierRepairs
				return true
			})
		}
	}
	loop := muxSession{
		relayFrame:    frameSize,
		halfClose:     s.config.HalfClose,
		tracePort:     s.tracePort,
		ctx:           owner,
		local:         g.localChannel,
		usage:         g.usageMonitor,
		reqNewConn:    requests,
		muxCon:        s.config.MuxCon,
		proxyProtocol: s.config.ProxyProtocol,
		sniffer:       s.config.Sniffer,
		limits:        s.limits,
		log:           s.logger,
		streams:       &s.streamCounter,
		sessions:      &s.sessionCounter,
		count: func(counter *int32, delta int32) {
			s.countGeneration(g.ctx, counter, delta)
		},
		carrierRepairs:      carrierRepairs,
		retryAfterOwnerLoss: retryAfterOwnerLoss,
	}
	if s.config.Mode == config.WSSMUX {
		loop.wssMux = true
		loop.udpWriteTimeout = udpIdleTimeout
	}
	return loop
}

// forwarder is this transport's forwarded ports for one generation.
func (s *WsMuxTransport) forwarder(g *wsMuxGen) portForwarder {
	f := portForwarder{
		expireQueued: s.session(g, g.ctx).dropLocal,
		ctx:          g.ctx, ports: s.config.Ports, acceptUDP: s.config.AcceptUDP,
		muxQueue: g.localChannel, limits: s.limits, listeners: &s.listeners, log: s.logger,
		tune:         nodelayTune(s.config.Nodelay, s.logger),
		tcpKeepAlive: s.config.KeepAlive,
	}
	if g.capacityRequests == nil {
		f.queued = muxRequestForGeneration(g.ctx, &s.counterMutex, &s.streamCounter, &s.sessionCounter, s.config.MuxCon, g.reqNewConnChan, s.logger)
	} else {
		f.queuedMuxDemand = func(created int64) { s.queueCapacityRequest(g, created) }
	}
	if s.config.Mode == config.WSSMUX {
		f.batchUDPReads = s.config.BandwidthMbps <= 0
		f.udpQueueBytes = wssMuxUDPQueueBytes
		drop := f.expireQueued
		f.expireQueued = func(local LocalTCPConn) {
			g.queueTimeouts.Add(1)
			drop(local)
		}
		f.onPairingRetry = func() { g.openRetries.Add(1) }
	}
	return f
}

// Keep the user's original deadline on the capacity request, even if the
// control channel only becomes writable after their connection expires.
func (s *WsMuxTransport) queueCapacityRequest(g *wsMuxGen, created int64) {
	s.counterMutex.Lock()
	if g.ctx.Err() != nil {
		s.counterMutex.Unlock()
		return
	}
	streams := atomic.AddInt32(&s.streamCounter, 1)
	eligible := g.eligibleCarriers(atomic.LoadInt32(&s.sessionCounter))
	s.counterMutex.Unlock()
	if muxNeedsCapacity(streams, eligible, s.config.MuxCon, s.logger) {
		s.retryCapacityRequest(g, created+pairingTimeout.Milliseconds())
	}
}

func (s *WsMuxTransport) retryQueuedDemandAfterRelease(g *wsMuxGen, owner context.Context, released <-chan struct{}) {
	if released != nil {
		wait, cancel := context.WithTimeout(g.ctx, pairingTimeout)
		defer cancel()
		select {
		case <-released:
		case <-wait.Done():
			return
		}
	}
	if g.ctx.Err() != nil {
		return
	}
	// Keep the user's deadline when a failed upgrade or a former owner
	// consumed the capacity request without providing a working carrier.
	created := g.localChannel.latestQueuedAdmission()
	if created == 0 {
		return
	}
	deadline := created + pairingTimeout.Milliseconds()
	if owner.Err() != nil {
		s.retryCapacityRequest(g, deadline)
		return
	}
	hasHeadroom := g.admissionSlots == nil || len(g.admissionSlots) < cap(g.admissionSlots)
	if hasHeadroom && g.ctx.Err() == nil && nowMillis() < deadline {
		g.capacityRequests.offerOnce(deadline)
	}
}

func (s *WsMuxTransport) retryCapacityRequest(g *wsMuxGen, deadline int64) {
	if g.ctx.Err() != nil || nowMillis() >= deadline {
		return
	}
	g.capacityRequests.offer(deadline)
}
