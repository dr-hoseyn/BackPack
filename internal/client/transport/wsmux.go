package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/handlers"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/xtaci/smux"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

type WsMuxTransport struct {
	// The generations of this transport and what outlives them: see
	// lifecycle.go.
	lifecycle

	config           *WsMuxConfig
	smuxConfig       *smux.Config
	sessions         muxPoolSessions
	poolLost         chan struct{}
	poolReady        chan struct{}
	poolSlotReleased chan struct{}
	poolDialFailed   chan struct{}
	dataRoutes       wsMuxDataRoutes
	controlRetry     wsMuxControlRetry
	tracePort        int
	confirmAdmission bool
	upgradeSlots     chan struct{}
}
type WsMuxConfig struct {
	RemoteAddr string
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
	HalfClose        time.Duration
	ConnPoolSize     int
	MaxSessions      int
	Mode             config.TransportType
	SimpleAuth       bool
	WSS              *network.WSSClientOptions
	AggressivePool   bool
	EdgeIP           string
	SO_RCVBUF        int
	SO_SNDBUF        int
	// MSS caps the largest TCP segment these connections send. Zero leaves it
	// to the kernel, which is the default and almost always right; it is set
	// where the path silently drops full-sized packets. See manage.SetMSS.
	MSS int
	// Outbound says how the connections that reach the tunnel server leave
	// this machine: through a proxy, from a chosen source address or
	// interface, under a routing mark. Nil dials directly. None of it is ever
	// applied to the dial to the local backend — see network/outbound.go.
	Outbound *network.Outbound
}

func NewWSMuxClient(parentCtx context.Context, cfg *WsMuxConfig, logger *logrus.Logger) *WsMuxTransport {
	// Initialize the TcpTransport struct
	client := &WsMuxTransport{
		smuxConfig: network.WSMuxSessionConfig(cfg.MuxVersion, network.MuxSettings{
			MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
		}, cfg.Mode == config.WSSMUX),
		config:   cfg,
		poolLost: make(chan struct{}, 1),
	}

	if cfg.Mode == config.WSSMUX {
		client.poolReady = make(chan struct{}, 1)
		client.poolSlotReleased = make(chan struct{}, 1)
		client.poolDialFailed = make(chan struct{}, 1)
		client.upgradeSlots = make(chan struct{}, client.maxPendingDials())
		client.confirmAdmission = os.Getenv("BP_WSSMUX_CONFIRM_ADMISSION") == "1"
		client.poolDialReleased = make(chan struct{}, 1)
		if port, err := strconv.ParseUint(os.Getenv("BP_WSSMUX_TRACE_BACKEND_PORT"), 10, 16); err == nil {
			client.tracePort = int(port)
		}
	}

	client.firstGeneration(parentCtx, logger, usageSpec{snifferLog: cfg.SnifferLog, sniffer: cfg.Sniffer})
	return client
}

func (c *WsMuxTransport) Start() {

	c.status.set(fmt.Sprintf("Disconnected (%s)", c.config.Mode))

	c.state.Go(c.channelDialer)
}

// DataReady reports whether the control channel has at least one established
// mux carrier. The transport fallback chain uses it for WSSMux.
func (c *WsMuxTransport) DataReady() bool {
	if c.config.Mode == config.WSSMUX {
		return c.Running() && c.state.Ctx().Err() == nil && c.sessions.hasLiveCarrier()
	}
	return c.Running() && atomic.LoadInt32(&c.poolConnections) > 0
}

func (c *WsMuxTransport) Restart() {
	c.restartWithCheck(nil)
}

func (c *WsMuxTransport) restartWithCheck(canRestart func() bool) {
	c.restartWhen(canRestart, nil, func() {
		drain(c.poolLost)
		if c.poolReady != nil {
			drain(c.poolReady)
			drain(c.poolSlotReleased)
			drain(c.poolDialFailed)
		}
		c.dataRoutes.reset()
		c.controlRetry = wsMuxControlRetry{}
	}, c.Start)
}

func (c *WsMuxTransport) channelDialer() {
	c.logger.Infof("attempting to establish a new %s control channel connection", c.config.Mode)

	// One backoff for this reconnect loop (see backoff.go): fixed-interval
	// retries become exponential, so a sustained outage is probed a few times a
	// minute rather than every second.
	bo := newBackoff(c.config.RetryInterval)

	for {
		select {
		case <-c.state.Ctx().Done():
			return
		default:

			tunnelWSConn, err := c.dialControl(c.state.Ctx())
			if err != nil {
				c.logger.Errorf("control channel dialer: %v", err)
				bo.Wait(c.state.Ctx())
				continue
			}
			c.activateControl(tunnelWSConn)
			return
		}
	}
}

func (c *WsMuxTransport) activateControl(conn *websocket.Conn) {
	if !c.state.adoptWSConn(conn, func() {
		// The watchdog reads the active peer, and recovery clears this status
		// after sealing the generation.
		metrics.ReportPeer(conn.RemoteAddr().String())
		c.status.set(fmt.Sprintf("Connected (%s)", c.config.Mode))
	}) {
		return
	}
	c.logger.Info("control channel established successfully")

	c.state.Go(c.poolMaintainer)
	loop := c.control()
	c.state.Go(func() { loop.run() })
}

func (c *WsMuxTransport) dialControl(ctx context.Context) (*websocket.Conn, error) {
	cfg := c.config
	dial := func(ctx context.Context, addr string, attempts int) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, cfg.Outbound, addr, cfg.EdgeIP, "/channel", cfg.DialTimeOut, cfg.KeepAlive, true, cfg.Token, cfg.Mode, cfg.SimpleAuth, attempts, 0, 0, cfg.MSS, cfg.WSS)
	}
	if cfg.Endpoints.Len() < 2 {
		return dial(ctx, cfg.Endpoints.Current(), 3)
	}
	if cfg.Mode == config.WSSMUX {
		timeout := cfg.DialTimeOut
		if timeout <= 0 {
			timeout = 45 * time.Second
		}
		budget, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		ctx = budget
	}

	// Sequential authenticated upgrades ensure only one attempt claims the
	// server's control channel. A quick sweep preserves fast failover.
	order := cfg.Endpoints.InPreferenceOrder()
	if addr := c.controlRetry.take(order); addr != "" {
		c.logger.Debugf("retrying control endpoint %s with the full dial timeout", addr)
		order = []string{addr}
	}
	splitBudget := cfg.Mode == config.WSSMUX && len(order) > 1
	var lastErr error
	for index, addr := range order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		attemptCtx := ctx
		cancel := func() {}
		if deadline, ok := ctx.Deadline(); ok && splitBudget {
			attemptCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(order)-index))
		}
		conn, err := dial(attemptCtx, addr, 1)
		cancel()
		if err == nil {
			c.controlRetry = wsMuxControlRetry{}
			cfg.Endpoints.Prefer(addr)
			return conn, nil
		}
		if splitBudget && errors.Is(err, context.DeadlineExceeded) {
			if c.controlRetry.timedOut == nil {
				c.controlRetry.timedOut = make(map[string]bool)
			}
			c.controlRetry.timedOut[addr] = true
		}
		lastErr = fmt.Errorf("%s: %w", addr, err)
		c.logger.Debugf("control endpoint failed: %v", lastErr)
	}
	return nil, lastErr
}

// poolMaintainer keeps the pool the right size. The policy is poolSizer's,
// shared with every other client transport — see poolmaintain.go.
func (c *WsMuxTransport) poolMaintainer() {
	p := poolSizer{
		mux:          true,
		ctx:          c.state.Ctx(),
		log:          c.logger,
		size:         c.config.ConnPoolSize,
		aggressive:   c.config.AggressivePool,
		open:         &c.poolConnections,
		taken:        &c.loadConnections,
		shrink:       c.controlFlow,
		dial:         c.tunnelDialer,
		spawn:        c.state.Go,
		pending:      &c.dialingConnections,
		maxSize:      c.poolLimit(),
		sessions:     &c.sessions,
		sessionLost:  c.poolLost,
		sessionReady: c.poolReady,
		maxPending:   c.maxPendingDials(),
	}
	if c.config.Mode == config.WSSMUX {
		p.adaptiveWS = true
		p.hybridAuto = c.config.Outbound != nil && c.config.Outbound.MPTCPRequired && os.Getenv("BP_HYBRID_AUTO") == "1"
		p.hybridHealth = c.config.Outbound != nil && c.config.Outbound.MPTCPRequired && os.Getenv("BP_HYBRID_HEALTH") == "1"
		p.startReservedDial = c.startPoolDial
		p.dialSlotReleased = c.poolDialReleased
		p.dialFailed = c.poolDialFailed
		endpoints := c.config.Endpoints.All()
		p.canDial = c.dataDialGate()
		p.routeRetryAt = func(now time.Time) time.Time { return c.dataRoutes.nextEligible(endpoints, now) }
		p.dataStats = func(idle int) *metrics.WSMuxDataStats {
			return &metrics.WSMuxDataStats{
				Pending: int(atomic.LoadInt32(&c.dialingConnections)), Idle: idle,
				Routes: c.dataRoutes.snapshot(c.config.Endpoints.InPreferenceOrder()),
			}
		}
	}
	p.maintain()
}

// control is this generation's control loop. The websocket server listens
// for each heartbeat to be answered.
func (c *WsMuxTransport) control() controlLoop {
	owner := c.state.Ctx()
	loop := c.lifecycle.control(controlwire.WS(c.state.WSConn()), c.config.KeepAlive, c.tunnelDialer, func() {
		c.restartWithCheck(func() bool {
			return c.state.Ctx() == owner && owner.Err() == nil
		})
	})
	loop.echoBeats = true
	if c.config.Mode == config.WSSMUX {
		loop.asked = c.wssMuxPendingCapacityRequests(loop.ctx)
	}
	return loop
}

func (c *WsMuxTransport) dataDialGate() func() bool {
	endpoints := c.config.Endpoints.All()
	return func() bool { return c.dataRoutes.anyAvailable(endpoints, time.Now()) }
}

func (c *WsMuxTransport) reserveTunnelDial() func() {
	finish, _ := c.beginPoolDial(c.poolLimit(), c.maxPendingDials())
	return finish
}

func (c *WsMuxTransport) finishTunnelDial(finish func()) {
	finish()
	c.notifyPoolSlotRelease()
}

func (c *WsMuxTransport) notifyPoolSlotRelease() {
	select {
	case c.poolSlotReleased <- struct{}{}:
	default:
	}
}

func (c *WsMuxTransport) startPoolDial(target int) bool {
	finish, ok := c.beginPoolDial(min(target, c.poolLimit()), c.maxPendingDials())
	if !ok {
		return false
	}
	if !c.state.tryGo(func() { c.dialReservedTunnel(time.Time{}, finish) }) {
		c.finishTunnelDial(finish)
		return false
	}
	return true
}

func (c *WsMuxTransport) tunnelDialer() {
	if finish := c.reserveTunnelDial(); finish != nil {
		c.dialReservedTunnel(time.Time{}, finish)
	}
}

func (c *WsMuxTransport) dialReservedTunnel(startBy time.Time, finish func()) error {
	ready := func() {
		c.finishTunnelDial(finish)
		finish = nil
	}
	defer func() {
		if finish != nil {
			ready()
			c.notifyFailedTunnelDial()
		}
	}()

	c.logger.Debugf("initiating new %s tunnel connection to address %s", c.config.Mode, c.config.RemoteAddr)

	mux := network.WSMuxOptions{
		Version: c.config.MuxVersion, PoolSize: c.config.ConnPoolSize, LocalIdle: c.config.Mode == config.WSSMUX, ConfirmAdmission: c.confirmAdmission,
	}
	tunnelWSConn, err := c.dialTunnelBefore(c.state.Ctx(), &mux, startBy)
	if err != nil {
		if !errors.Is(err, network.ErrWSMuxCapacity) && !errors.Is(err, errWSMuxCooldown) && !errors.Is(err, errWSMuxUpgradeExpired) {
			c.logger.Errorf("tunnel server dialer: %v", err)
		}
		return err
	}

	if c.config.Mode != config.WSSMUX {
		defer c.state.Own(tunnelWSConn)()
	}

	c.handleSession(tunnelWSConn, mux, ready)
	return nil
}

func (c *WsMuxTransport) notifyFailedTunnelDial() {
	select {
	case c.poolDialFailed <- struct{}{}:
	default:
	}
}

// Limit concurrent TLS upgrades when a lost pool has a large target.
func (c *WsMuxTransport) maxPendingDials() int {
	if c.config.Mode == config.WSSMUX {
		return 16
	}
	return 0
}

// Reserve both upgrade slots before extending the first attempt. If only one
// is free, sequential attempts must keep enough time for the backup.
// The returned function releases one slot at a time.
func (c *WsMuxTransport) reserveUpgradePair() (releaseSlot func(), ok bool) {
	if c.upgradeSlots == nil {
		return func() {}, true
	}
	select {
	case c.upgradeSlots <- struct{}{}:
	default:
		return nil, false
	}
	select {
	case c.upgradeSlots <- struct{}{}:
		return func() { <-c.upgradeSlots }, true
	default:
		<-c.upgradeSlots
		return nil, false
	}
}

var (
	errWSMuxUpgradeDeferred = errors.New("wssmux upgrade deferred before dialing")
	errWSMuxUpgradeExpired  = errors.New("wssmux capacity request expired before dialing")
)

func (c *WsMuxTransport) dialTunnel(ctx context.Context, mux *network.WSMuxOptions) (*websocket.Conn, error) {
	return c.dialTunnelBefore(ctx, mux, time.Time{})
}

// startBy limits capacity requests while queued for their first upgrade. An
// upgrade that already started keeps its normal handshake and failover budget.
func (c *WsMuxTransport) dialTunnelBefore(ctx context.Context, mux *network.WSMuxOptions, startBy time.Time) (_ *websocket.Conn, resultErr error) {
	const maxAttempts = 3
	cfg := c.config
	upgrade := func(ctx context.Context, addr string, attempts int, timeout time.Duration, options *network.WSMuxOptions) (*websocket.Conn, error) {
		return network.WebSocketDialer(ctx, cfg.Outbound, addr, cfg.EdgeIP, "/tunnel", timeout, cfg.KeepAlive, cfg.Nodelay, cfg.Token, cfg.Mode, cfg.SimpleAuth, attempts, cfg.SO_RCVBUF, cfg.SO_SNDBUF, cfg.MSS, cfg.WSS, options)
	}
	options := *mux
	var attempted atomic.Bool
	var capacityErr, temporaryErr error
	if cfg.Mode == config.WSSMUX {
		defer func() {
			// A later route failure can explain the same unsuccessful
			// round without erasing an earlier admission rejection or interruption.
			if capacityErr != nil && resultErr != nil && !errors.Is(resultErr, network.ErrWSMuxCapacity) {
				resultErr = errors.Join(resultErr, capacityErr)
			}
			if temporaryErr != nil && resultErr != nil && !retryableWSMuxUpgrade(resultErr) {
				resultErr = errors.Join(resultErr, temporaryErr)
			}
			if !attempted.Load() && (errors.Is(resultErr, errWSMuxCooldown) || errors.Is(resultErr, network.ErrWSMuxCapacity)) {
				resultErr = fmt.Errorf("%w: %w", errWSMuxUpgradeDeferred, resultErr)
			}
		}()
	}
	checkUpgradeStart := func(ctx context.Context, now time.Time) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !startBy.IsZero() && !attempted.Load() && !now.Before(startBy) {
			return errWSMuxUpgradeExpired
		}
		return nil
	}
	dialUpgrade := func(ctx context.Context, addr string, attempts int, timeout time.Duration, options *network.WSMuxOptions, started *time.Time, retryOf time.Time) (conn *websocket.Conn, err error) {
		now := time.Now()
		if err := checkUpgradeStart(ctx, now); err != nil {
			return nil, err
		}
		*started = now
		if cfg.Mode == config.WSSMUX {
			// Check after acquiring an upgrade slot. A failure from another
			// dial may have opened this circuit while we waited.
			probe, admitErr := c.dataRoutes.begin(addr, *started, retryOf)
			if admitErr != nil {
				// A route skipped at the local gate never used an attempt.
				*started = time.Time{}
				return nil, admitErr
			}
			// Admission may have waited behind a sibling updating route
			// state. Only the time after that gate can start an upgrade.
			now = time.Now()
			if err := checkUpgradeStart(ctx, now); err != nil {
				c.dataRoutes.finish(addr, *started, retryOf, probe, context.Canceled)
				*started = time.Time{}
				return nil, err
			}
			*started = now
			attempted.Store(true)
			defer func() { c.dataRoutes.finish(addr, *started, retryOf, probe, err) }()
		}
		return upgrade(ctx, addr, attempts, timeout, options)
	}
	dial := func(ctx context.Context, addr string, attempts int, budget func() time.Duration, options *network.WSMuxOptions, started *time.Time, retryOf time.Time) (*websocket.Conn, error) {
		if c.upgradeSlots != nil {
			wait := ctx
			if !startBy.IsZero() && !attempted.Load() {
				var cancel context.CancelFunc
				wait, cancel = context.WithDeadlineCause(ctx, startBy, errWSMuxUpgradeExpired)
				defer cancel()
			}
			select {
			case c.upgradeSlots <- struct{}{}:
				defer func() { <-c.upgradeSlots }()
			case <-wait.Done():
				return nil, context.Cause(wait)
			}
		}
		timeout := budget()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return dialUpgrade(ctx, addr, attempts, timeout, options, started, retryOf)
	}
	first := cfg.Endpoints.Next()
	endpointCount := cfg.Endpoints.Len()
	if endpointCount < 2 {
		attempts := maxAttempts
		if cfg.Mode == config.WSSMUX {
			attempts = 1 // the route breaker paces retries across pool workers
		}
		var started time.Time
		conn, err := dial(ctx, first, attempts, func() time.Duration { return cfg.DialTimeOut }, &options, &started, time.Time{})
		if err == nil {
			*mux = options
		}
		return conn, err
	}
	timeout := cfg.DialTimeOut
	if cfg.Mode == config.WSSMUX {
		// Explore alternatives quickly, then give a slow but viable route
		// its remaining budget if this round found no ready backup.
		if timeout <= 0 {
			timeout = 45 * time.Second
		}
		round, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		ctx = round
		timeout = min(timeout, 800*time.Millisecond)
	}

	// Start with the preferred route, including ordinary backups whose
	// control and data upgrades may fail independently. Data dials never
	// move the control preference.
	var err error
	attempts := 0
	var attemptedRoutes [maxAttempts]string
	quickRoutes := attemptedRoutes[:0]
	var slowRoutes [maxAttempts]string
	var slowStarted [maxAttempts]time.Time
	slowCount := 0
	collectTimeouts := cfg.Mode == config.WSSMUX
	quickAttempt := func(addr string, remaining int) time.Duration {
		if cfg.Mode == config.WSSMUX {
			budget := c.dataRoutes.quickBudget(addr, timeout, cfg.DialTimeOut)
			deadline, _ := ctx.Deadline()
			return min(budget, time.Until(deadline)/time.Duration(remaining))
		}
		return timeout
	}
	record := func(addr string, start time.Time, dialErr error) {
		if errors.Is(dialErr, context.Canceled) || errors.Is(dialErr, errWSMuxCooldown) {
			return
		}
		err = dialErr
		if errors.Is(dialErr, network.ErrWSMuxCapacity) {
			capacityErr = dialErr
		}
		if retryableWSMuxUpgrade(dialErr) {
			temporaryErr = dialErr
		}
		if cfg.Mode != config.WSSMUX && ctx.Err() == nil && !start.IsZero() {
			c.dataRoutes.recordResult(addr, start, dialErr, false)
		}
		if collectTimeouts && !start.IsZero() {
			quickRoutes = append(quickRoutes, addr)
			var timeoutErr net.Error
			if slowCount < len(slowRoutes) && errors.As(dialErr, &timeoutErr) && timeoutErr.Timeout() {
				slowRoutes[slowCount], slowStarted[slowCount] = addr, start
				slowCount++
			}
		}
		if dialErr != nil {
			c.logger.Debugf("tunnel endpoint %s failed: %v", addr, dialErr)
		}
	}
	try := func(addr string, budget func() time.Duration, retryOf time.Time) *websocket.Conn {
		var start time.Time
		resultOptions := options
		conn, dialErr := dial(ctx, addr, 1, budget, &resultOptions, &start, retryOf)
		if !retryOf.IsZero() && !start.IsZero() {
			c.dataRoutes.recordFullContinuation(addr, start)
		}
		if !start.IsZero() || cfg.Mode != config.WSSMUX {
			attempts++
		}
		record(addr, start, dialErr)
		if dialErr == nil {
			*mux = resultOptions
		}
		return conn
	}
	firstAvailable := c.dataRoutes.available(first, time.Now())
	firstTried := false
	if firstAvailable {
		budget := func() time.Duration { return quickAttempt(first, min(endpointCount, maxAttempts)) }
		if cfg.Mode != config.WSSMUX || budget() >= quickAttempt(first, 1) {
			firstTried = true
			if conn := try(first, budget, time.Time{}); conn != nil {
				return conn, nil
			}
		}
	}
	order := cfg.Endpoints.InPreferenceOrder()
	offset := 0
	spread := cfg.Endpoints.Spread()
	rotateAvailable := cfg.Mode == config.WSSMUX && spread && len(order) > 2
	if rotateAvailable {
		// Share fallback traffic across eligible siblings whether the
		// first route was already cooling down or fails during this dial.
		order = c.dataRoutes.availableFallbacks(order, first, time.Now())
		if len(order) > 1 {
			offset = int((c.dataRoutes.fallbackCursor.Add(1) - 1) % uint64(len(order)))
		}
	} else if len(order) > maxAttempts && !spread && (cfg.Mode == config.WSSMUX || !cfg.Endpoints.DataHealthSteering()) {
		// A short attempt budget must not permanently hide later backups
		// when the preferred route and the first alternatives fail slowly.
		order = slices.DeleteFunc(order, func(addr string) bool { return addr == first })
		offset = int((c.dataRoutes.fallbackCursor.Add(1) - 1) % uint64(len(order)))
	}
	var candidateBuffer [maxAttempts]string
	candidates := candidateBuffer[:0]
	limit := maxAttempts
	if firstAvailable {
		limit--
	}
	// Keep extra WSSMux candidates in case a route closes its circuit
	// between selection and acquisition of an upgrade slot.
	for i := 0; i < len(order) && (cfg.Mode == config.WSSMUX || len(candidates) < limit); i++ {
		addr := order[(i+offset)%len(order)]
		if rotateAvailable || (addr != first && c.dataRoutes.available(addr, time.Now())) {
			candidates = append(candidates, addr)
		}
	}
	startBackup := 0
	if firstAvailable && !firstTried {
		remaining := min(len(candidates), limit)
		firstBudget := quickAttempt(first, remaining+1)
		if cfg.Mode == config.WSSMUX && remaining > 0 {
			extended := quickAttempt(first, 1)
			if extended > firstBudget && firstBudget > 0 {
				if releaseSlot, ok := c.reserveUpgradePair(); ok {
					firstTried = true
					headStart := firstBudget
					if remaining > 1 {
						// Keep a head start for the preferred route, but
						// leave most of the round to the two serial backups.
						headStart = firstBudget / time.Duration(remaining+1)
					}
					conn, used, visited := raceWSMuxDataRoutes(ctx, first, candidates[:remaining], extended, headStart,
						func(ctx context.Context, addr string, budget time.Duration, options *network.WSMuxOptions, started *time.Time) (*websocket.Conn, error) {
							return dialUpgrade(ctx, addr, 1, budget, options, started, time.Time{})
						}, quickAttempt, mux, releaseSlot, record)
					if conn != nil {
						return conn, nil
					}
					attempts, startBackup = used, visited
				}
			}
		}
		if !firstTried {
			if conn := try(first, func() time.Duration { return quickAttempt(first, remaining+1) }, time.Time{}); conn != nil {
				return conn, nil
			}
		}
	}
	tryCandidates := func(candidates []string) (*websocket.Conn, error) {
		for i, addr := range candidates {
			if attempts >= maxAttempts {
				break
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			remaining := min(len(candidates)-i, maxAttempts-attempts)
			if conn := try(addr, func() time.Duration { return quickAttempt(addr, remaining) }, time.Time{}); conn != nil {
				return conn, nil
			}
		}
		return nil, nil
	}
	if conn, err := tryCandidates(candidates[startBackup:]); conn != nil || err != nil {
		return conn, err
	}
	if cfg.Mode == config.WSSMUX && attempts < maxAttempts && ctx.Err() == nil {
		// A route omitted at selection or blocked at admission can recover
		// during another upgrade. Revisit ready routes once before spending
		// the remaining round on an earlier timeout.
		candidates = candidates[:0]
		now := time.Now()
		for _, addr := range cfg.Endpoints.InPreferenceOrder() {
			if !slices.Contains(quickRoutes, addr) && c.dataRoutes.available(addr, now) {
				candidates = append(candidates, addr)
			}
		}
		if conn, err := tryCandidates(candidates); conn != nil || err != nil {
			return conn, err
		}
	}
	if slowCount > 0 && ctx.Err() == nil {
		slowCount = c.dataRoutes.selectContinuations(slowRoutes[:slowCount], slowStarted[:slowCount], time.Now(), false)
	}
	if cfg.Mode != config.WSSMUX && attempts == 0 {
		conn := try(first, func() time.Duration { return timeout }, time.Time{})
		return conn, err
	}
	routes := slowRoutes[:slowCount]
	if slowCount > 0 && ctx.Err() == nil {
		collectTimeouts = false
		deadline, _ := ctx.Deadline()
		remainingBudget := func(_ string, count int) time.Duration {
			return time.Until(deadline) / time.Duration(count)
		}
		raced := false
		// A quick timeout identifies a candidate for another attempt. Give
		// the preferred candidate and the backups separate upgrade slots
		// when possible so a stalled route cannot consume the entire round.
		if len(routes) > 1 {
			if releaseSlot, ok := c.reserveUpgradePair(); ok {
				raced = true
				var conn *websocket.Conn
				claimedAt := time.Now()
				count := c.dataRoutes.selectContinuations(routes, slowStarted[:slowCount], claimedAt, true)
				if count > 0 {
					routes = routes[:count]
					conn, _, _ = raceWSMuxDataRoutes(ctx, routes[0], routes[1:], remainingBudget(routes[0], 1), 0,
						func(ctx context.Context, addr string, budget time.Duration, options *network.WSMuxOptions, started *time.Time) (*websocket.Conn, error) {
							retryOf := slowStarted[slices.Index(routes, addr)]
							if addr != routes[0] {
								return dialUpgrade(ctx, addr, 1, budget, options, started, retryOf)
							}
							// This probe was claimed when the continuation window was assigned.
							if err := ctx.Err(); err != nil {
								c.dataRoutes.finish(addr, time.Time{}, retryOf, true, context.Canceled)
								return nil, err
							}
							*started = claimedAt
							conn, dialErr := upgrade(ctx, addr, 1, budget, options)
							c.dataRoutes.finish(addr, *started, retryOf, true, dialErr)
							c.dataRoutes.recordFullContinuation(addr, *started)
							return conn, dialErr
						}, remainingBudget, mux, releaseSlot, record)
				} else {
					releaseSlot()
					releaseSlot()
				}
				if conn != nil {
					return conn, nil
				}
			}
		}
		if !raced {
			budget := func() time.Duration { return time.Until(deadline) }
			for i := 0; i < len(routes) && ctx.Err() == nil; i++ {
				if i != 0 {
					count := c.dataRoutes.selectContinuations(routes[i:], slowStarted[i:len(routes)], time.Now(), false)
					routes = routes[:i+count]
					if count == 0 {
						break
					}
				}
				before := attempts
				if conn := try(routes[i], budget, slowStarted[i]); conn != nil {
					return conn, nil
				}
				// A route can become blocked while the only upgrade slot is
				// occupied. Pass its window along if no upgrade began.
				if attempts != before {
					break
				}
			}
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err == nil {
		return nil, c.dataRoutes.blockedReason(cfg.Endpoints.All(), time.Now())
	}
	return nil, err
}

// The preferred attempt keeps its own budget. Backups share a second slot
// and advance independently, with one result chosen for the whole round.
func raceWSMuxDataRoutes(ctx context.Context, primary string, backups []string, primaryBudget, headStart time.Duration,
	dial func(context.Context, string, time.Duration, *network.WSMuxOptions, *time.Time) (*websocket.Conn, error),
	backupBudget func(string, int) time.Duration, mux *network.WSMuxOptions, releaseSlot func(), record func(string, time.Time, error),
) (conn *websocket.Conn, used, visited int) {
	releasePrimary := sync.OnceFunc(releaseSlot)
	releaseBackup := sync.OnceFunc(releaseSlot)
	// A cancelled race can skip a dial callback entirely.
	defer releasePrimary()
	defer releaseBackup()
	if len(backups) == 0 {
		releaseBackup()
	}

	type attempt struct {
		started time.Time
		err     error
	}
	var first attempt
	backupAttempts := make([]attempt, len(backups))
	primaryOptions, backupOptions := *mux, *mux
	firstDone := make(chan struct{})
	timer := time.NewTimer(headStart)
	defer timer.Stop()
	racers := []string{primary}
	if len(backups) != 0 {
		racers = append(racers, backups[0])
	}
	conn, winner, _ := network.Race(ctx, racers, 0, func(ctx context.Context, addr string) (*websocket.Conn, error) {
		if addr == primary {
			defer close(firstDone)
			defer releasePrimary()
			conn, err := dial(ctx, primary, primaryBudget, &primaryOptions, &first.started)
			first.err = err
			return conn, err
		}
		defer releaseBackup()
		select {
		case <-firstDone:
			if first.err == nil {
				return nil, nil
			}
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		var err error
		for i, backup := range backups {
			budget := backupBudget(backup, len(backups)-i)
			if budget <= 0 || ctx.Err() != nil {
				return nil, context.DeadlineExceeded
			}
			visited = i + 1
			current := &backupAttempts[i]
			options := backupOptions
			conn, dialErr := dial(ctx, backup, budget, &options, &current.started)
			err, current.err = dialErr, dialErr
			if conn != nil {
				backupOptions = options
				return conn, nil
			}
		}
		return nil, err
	})
	record(primary, first.started, first.err)
	if !first.started.IsZero() {
		used++
	}
	for i, attempt := range backupAttempts[:visited] {
		if !attempt.started.IsZero() {
			used++
		}
		record(backups[i], attempt.started, attempt.err)
	}
	if conn != nil {
		*mux = primaryOptions
		if winner != primary {
			*mux = backupOptions
		}
	}
	return conn, used, visited
}

func (c *WsMuxTransport) handleSession(tunnelConn *websocket.Conn, mux network.WSMuxOptions, finishDial func()) {
	ctx := c.state.Ctx()
	cfg := *c.smuxConfig
	cfg.Version = mux.NegotiatedVersion
	wire := network.WSMuxStream(tunnelConn)
	var carrier net.Conn
	secure := c.config.Mode == config.WSSMUX
	if secure {
		carrier = tunnelConn.NetConn()
		if out := c.config.Outbound; out != nil && out.MPTCPRequired {
			network.EnableHybridBatching(&cfg, wire)
		}
	}
	var muxProgress *network.MuxWriteProgress
	if c.config.HalfClose > 0 {
		muxProgress = new(network.MuxWriteProgress)
	}
	session, err := network.NewWatchedWSMuxSession(wire, carrier, &cfg, smux.Server, nil, muxProgress)
	if err != nil {
		c.logger.Errorf("failed to create mux session: %v", err)
		if secure {
			// A failed constructor has not taken ownership of the wire.
			done := make(chan struct{})
			go func() {
				defer close(done)
				wire.Close()
			}()
			select {
			case <-done:
			case <-ctx.Done():
			}
		}
		return
	}

	waitForWire := func() {
		select {
		case <-session.WireClosed():
		case <-ctx.Done():
		}
	}
	if ctx.Err() != nil || session.IsClosed() {
		if secure {
			session.CloseAsync()
			waitForWire()
		} else {
			session.Close()
		}
		return
	}
	defer func() {
		if secure {
			// Hold the physical slot while the current generation can dial.
			waitForWire()
		}
		atomic.AddInt32(&c.poolConnections, -1)
		c.notifyPoolSlotRelease()
		if ctx.Err() == nil {
			select {
			case c.poolLost <- struct{}{}:
			default:
			}
		}
	}()
	defer c.sessions.register(session, muxRetirement{supported: mux.Retirement, localIdle: mux.LocalIdle, socket: carrier, auto: cfg.DelayedWrites != nil})()

	// Keep the pending reservation through session setup. Publish the live
	// carrier before clearing that reservation so the ceiling holds.
	atomic.AddInt32(&c.poolConnections, 1)
	finishDial()
	select {
	case c.poolReady <- struct{}{}:
	default:
	}

	backend := c.backend()
	backend.muxProgress = muxProgress
	if backend.relayFrame > 0 {
		backend.relayBudget = handlers.NewMuxRelayBufferBudget(cfg.Version)
	}
	if c.tracePort != 0 {
		backend.tracePort = c.tracePort
		backend.traceCarrier = tunnelConn.NetConn()
	}
	if secure {
		backend.carrierDone = session.CloseChan()
		backend.muxOwnerDone = ctx.Done()
		c.serveSessionWithClose(session, tunnelConn.RemoteAddr(), backend, session.CloseAsync)
	} else {
		c.serveSession(session, tunnelConn.RemoteAddr(), backend)
	}
}

// backend is how this transport's users reach the local service. See
// backend.go.
func (c *WsMuxTransport) backend() backendOpts {
	frameSize := 0
	if c.config.Mode == config.WSSMUX {
		frameSize = c.smuxConfig.MaxFrameSize
	}
	return backendOpts{
		wssMux:      c.config.Mode == config.WSSMUX,
		relayFrame:  frameSize,
		halfClose:   c.config.HalfClose,
		dialTimeout: c.config.DialTimeOut,
		keepAlive:   c.config.KeepAlive,
		rcvBuf:      0,
		sndBuf:      0,
		mss:         0,
		sniffer:     c.config.Sniffer,
	}
}

// An explicit operational ceiling is independent of lazy receive windows:
// limiting all peers by window capacity would strand large numbers of idle
// users even when CPU and resident memory remain available.
func (c *WsMuxTransport) poolLimit() int {
	if c.config.MaxSessions > 0 {
		return max(c.config.ConnPoolSize, c.config.MaxSessions)
	}
	return muxPoolLimit(c.config.ConnPoolSize)
}
