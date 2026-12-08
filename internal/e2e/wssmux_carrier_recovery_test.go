package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
)

func (p *controlledPath) transferred() map[net.Conn]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	current := make(map[net.Conn]int64, len(p.active))
	for conn, flow := range p.active {
		current[conn] = flow.bytes.Load()
	}
	return current
}

func TestWSSMuxReplacesOneFailedDataCarrierDuringTraffic(t *testing.T) {
	testWSSMuxRepeatedCarrierRecovery(t, 1)
}

func TestWSSMuxReplacesFailedDataCarriersRepeatedly(t *testing.T) {
	testWSSMuxRepeatedCarrierRecovery(t, 5)
}

func TestWSSMuxQuietRecoveryWithoutCarrierCuts(t *testing.T) {
	if os.Getenv("BP_WSSMUX_RECOVERY_QUIET_USERS") == "" {
		t.Skip("set BP_WSSMUX_RECOVERY_QUIET_USERS to run the quiet-user control")
	}
	testWSSMuxRepeatedCarrierRecovery(t, 0)
}

func testWSSMuxRepeatedCarrierRecovery(t *testing.T, cuts int) {
	t.Helper()
	congestion := os.Getenv("BP_WSSMUX_RECOVERY_CONGESTION")
	if congestion != "" {
		if congestion != "bbr" && congestion != "cubic" {
			t.Fatalf("BP_WSSMUX_RECOVERY_CONGESTION must be bbr or cubic, got %q", congestion)
		}
		previous := network.TCPCongestion
		network.TCPCongestion = congestion
		t.Cleanup(func() { network.TCPCongestion = previous })
	}
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "wssmux-data-carrier-recovery-test-token"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	path := newControlledPath(t, server.BindAddr)
	setupWSSMuxRecoveryPath(t, path.addr)
	client := baseClientConfig("wssmux", path.addr, token, nil)
	if raw := os.Getenv("BP_WSSMUX_RECOVERY_MUX_VERSION"); raw != "" {
		version, err := strconv.Atoi(raw)
		if err != nil || (version != 1 && version != 2) {
			t.Fatalf("BP_WSSMUX_RECOVERY_MUX_VERSION must be 1 or 2, got %q", raw)
		}
		server.MuxVersion, client.MuxVersion = version, version
		t.Logf("quiet recovery using explicit smux version %d", version)
	}
	poolSize := 8
	if raw := os.Getenv("BP_WSSMUX_RECOVERY_POOL"); raw != "" {
		var err error
		poolSize, err = strconv.Atoi(raw)
		if err != nil || poolSize < 2 || poolSize > 128 {
			t.Fatalf("invalid recovery pool size %q", raw)
		}
	}
	client.ConnectionPool, client.WSMuxMaxSessions = poolSize, poolSize
	quietUsers := min(32, poolSize*server.MuxCon/2)
	if raw := os.Getenv("BP_WSSMUX_RECOVERY_QUIET_USERS"); cuts != 1 && raw != "" {
		var err error
		quietUsers, err = strconv.Atoi(raw)
		if err != nil || quietUsers < 32 || quietUsers > 1000 {
			t.Fatalf("BP_WSSMUX_RECOVERY_QUIET_USERS must be in [32,1000], got %q", raw)
		}
		// Keep half the stream capacity free for traffic during recovery.
		server.MuxCon = max(server.MuxCon, (2*quietUsers+poolSize-1)/poolSize)
	}
	tun := runPair(t, server, client, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	waitWSSMuxRecoveryCondition(t, 10*time.Second, "initial WSSMux pool", func() bool {
		return len(path.transferred()) == poolSize+1 // including the control carrier
	})

	// Match verified user traffic to its physical carrier by observing its
	// reply through the TCP proxy. No payload inspection in the proxy.
	payload := randomPayload(t, 128<<10)
	var victim, sibling net.Conn
	var victimCarrier net.Conn
	for range poolSize {
		user, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { user.Close() })
		carrier := wssmuxEchoCarrier(t, path, user, payload)
		if victim == nil {
			victim, victimCarrier = user, carrier
		} else if carrier != victimCarrier {
			sibling = user
			break
		}
	}
	if sibling == nil {
		t.Fatal("could not establish a user on a separate data carrier")
	}
	if congestion != "" {
		logQuietRecoveryTCP(t, "initial", victim, victimCarrier)
	}

	firstVictimCarrier := victimCarrier
	type quietUser struct {
		conn, carrier net.Conn
		idleSince     time.Time
	}
	var quiet []quietUser
	if cuts != 1 {
		// Leave room for the original streams and new admissions during
		// recovery. Attribute each quiet user before starting the bulk copy.
		for range quietUsers {
			user, err := net.DialTimeout("tcp", tun.Entry, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = user.Close() })
			carrier := wssmuxEchoCarrier(t, path, user, payload[:8<<10])
			quiet = append(quiet, quietUser{conn: user, carrier: carrier, idleSince: time.Now()})
		}
	}

	bulkReady := make(chan error, 1)
	bulkDone := make(chan error, 1)
	bulkCtx, stopBulk := context.WithCancel(t.Context())
	defer stopBulk()
	go func() {
		err := wssmuxRecoveryEcho(sibling, payload)
		bulkReady <- err
		for err == nil {
			select {
			case <-bulkCtx.Done():
				bulkDone <- nil
				return
			default:
				err = wssmuxRecoveryEcho(sibling, payload)
			}
		}
		bulkDone <- err
	}()
	if err := <-bulkReady; err != nil {
		t.Fatal(err)
	}

	collector := &metrics.Collector{}
	rounds := cuts
	if cuts == 0 {
		rounds = 5
	}
	for cut := range rounds {
		if cuts == 0 {
			// Cover the same short traffic while the bulk stream is active.
			time.Sleep(250 * time.Millisecond)
			for range 12 {
				if err := tun.roundTrip(payload[:128]); err != nil {
					t.Fatalf("control round %d: fresh user failed: %v", cut+1, err)
				}
			}
			continue
		}
		before := path.transferred()
		path.mu.Lock()
		flow := path.active[victimCarrier]
		path.mu.Unlock()
		if flow == nil {
			t.Fatalf("cut %d: selected carrier ended before fault injection", cut+1)
		}
		cutAt := time.Now()
		flow.stop()

		var replacement net.Conn
		waitWSSMuxRecoveryCondition(t, 5*time.Second, "replacement WSSMux carrier", func() bool {
			active := path.transferred()
			if _, exists := active[victimCarrier]; exists || len(active) != poolSize+1 {
				return false
			}
			admission := collector.Snapshot().WSMuxAdmission
			if admission == nil || admission.Carriers != poolSize {
				return false
			}
			for conn := range active {
				if _, existed := before[conn]; !existed {
					replacement = conn
					return true
				}
			}
			return false
		})
		t.Logf("data carrier %d replaced after %s", cut+1, time.Since(cutAt).Round(time.Millisecond))
		after := path.transferred()
		for conn := range before {
			if _, ok := after[conn]; !ok && conn != victimCarrier {
				t.Fatalf("cut %d: a sibling carrier or the independent control connection was replaced", cut+1)
			}
		}

		if cut == 0 {
			wssmuxWaitForClosedUser(t, victim)
			_ = victim.Close()
		}
		for range 12 {
			if err := tun.roundTrip(payload[:128]); err != nil {
				t.Fatalf("cut %d: fresh user failed after data carrier recovery: %v", cut+1, err)
			}
		}
		victimCarrier = replacement
	}
	stopBulk()
	if err := <-bulkDone; err != nil {
		t.Fatalf("traffic on the healthy carrier failed: %v", err)
	}
	var survived, displaced, late int
	replyTimes := make([]time.Duration, 0, len(quiet))
	defer func() {
		if len(replyTimes) == 0 {
			return
		}
		slices.Sort(replyTimes)
		percentile := func(percent int) time.Duration {
			return replyTimes[(len(replyTimes)*percent+99)/100-1].Round(time.Millisecond)
		}
		t.Logf("quiet reply durations: cuts=%d exact=%d late=%d p50=%s p95=%s p99=%s max=%s",
			cuts, len(replyTimes), late, percentile(50), percentile(95), percentile(99), percentile(100))
	}()
	for i, user := range quiet {
		if cuts != 0 && user.carrier == firstVictimCarrier {
			wssmuxWaitForClosedUser(t, user.conn)
			displaced++
			continue
		}
		idle := time.Since(user.idleSince)
		echoStart := time.Now()
		var lateDuration time.Duration
		onReplyError := func(reply []byte, n int, err error) {
			start := time.Now()
			path.sampleQuietRecovery(t, user.conn, user.carrier)
			var timeout net.Error
			if !errors.As(err, &timeout) || !timeout.Timeout() {
				return
			}
			// Capture both endpoints of the impaired socket. Run the initial
			// dump alongside the reader to keep its latency measurement intact.
			captured := make(chan struct{})
			go func() {
				defer close(captured)
				logQuietRecoveryTCP(t, "timeout", user.conn, user.carrier)
			}()
			defer func() { <-captured }()
			// Keep the original result. Observe an already outstanding reply
			// to distinguish late delivery from a persistent stall.
			if err := user.conn.SetReadDeadline(start.Add(8 * time.Second)); err != nil {
				t.Logf("quiet reply observation could not extend the read deadline: %v", err)
				return
			}
			m, err := io.ReadFull(user.conn, reply[n:])
			extra := time.Since(start)
			exact := n+m == len(reply) && bytes.Equal(reply, payload)
			if exact && err == nil {
				lateDuration = time.Since(echoStart)
			}
			t.Logf("quiet reply after the original timeout: idle=%s extra=%s bytes=%d/%d exact=%t err=%v",
				idle.Round(time.Millisecond), extra.Round(time.Millisecond), n+m, len(reply), exact, err)
			path.sampleQuietRecovery(t, user.conn, user.carrier)
			logQuietRecoveryTCP(t, "after observation", user.conn, user.carrier)
		}
		if err := wssmuxEchoObserved(user.conn, payload, wssmuxEchoTimeout, onReplyError); err != nil {
			carriers := path.transferred()
			_, live := carriers[user.carrier]
			message := fmt.Sprintf("quiet user %d/%d after %d cuts, verified=%d closed=%d carrier=%s live=%t carriers=%d tcp=%+v: %v",
				i+1, len(quiet), cuts, survived, displaced, user.carrier.RemoteAddr(), live, len(carriers), network.SampleMuxTCP(user.carrier), err)
			if lateDuration == 0 {
				t.Fatal(message)
			}
			// A byte-exact late reply still fails the original gate. Keep
			// measuring the other quiet users to estimate its frequency.
			t.Error(message)
			late++
			replyTimes = append(replyTimes, lateDuration)
		} else {
			replyTimes = append(replyTimes, time.Since(echoStart))
		}
		survived++
		if survived%100 == 0 {
			t.Logf("quiet users after %d cuts: %d verified survivors so far", cuts, survived)
		}
	}
	if len(quiet) > 0 {
		if survived == 0 {
			t.Fatal("no quiet users covered a surviving data carrier")
		}
		t.Logf("quiet users after %d cuts: %d verified survivors, %d closed on the cut carrier", cuts, survived, displaced)
	}
}

func logQuietRecoveryTCP(t *testing.T, phase string, user, carrier net.Conn) {
	t.Helper()
	if runtime.GOOS != "linux" || os.Getenv("BP_WSSMUX_RECOVERY_NETEM") != "1" {
		return
	}
	_, carrierPort, err := net.SplitHostPort(carrier.RemoteAddr().String())
	if err != nil {
		t.Logf("quiet %s TCP capture could not identify the carrier: %v", phase, err)
		return
	}
	_, userPort, err := net.SplitHostPort(user.LocalAddr().String())
	if err != nil {
		t.Logf("quiet %s TCP capture could not identify the user: %v", phase, err)
		return
	}
	filter := fmt.Sprintf("( sport = :%s or dport = :%s or sport = :%s or dport = :%s )",
		carrierPort, carrierPort, userPort, userPort)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	at := time.Now()
	out, err := exec.CommandContext(ctx, "ss", "-tinm", filter).CombinedOutput()
	t.Logf("quiet %s TCP capture at %s: %v\n%s", phase, at.Format(time.RFC3339Nano), err, out)
}

func (p *controlledPath) sampleQuietRecovery(t *testing.T, user, carrier net.Conn) {
	t.Helper()
	p.mu.Lock()
	flow := p.active[carrier]
	var upstream net.Conn
	var written int64
	if flow != nil {
		upstream = flow.upstream
		written = flow.bytes.Load()
	}
	p.mu.Unlock()
	t.Logf("quiet timeout sockets: user=%+v carrier client-side=%+v proxy written=%d",
		network.SampleMuxTCP(user), network.SampleMuxTCP(carrier), written)
	if upstream != nil {
		t.Logf("quiet timeout carrier server-side: %s to %s TCP %+v",
			upstream.LocalAddr(), upstream.RemoteAddr(), network.SampleMuxTCP(upstream))
	}
}

func setupWSSMuxRecoveryPath(t *testing.T, proxyAddr string) {
	t.Helper()
	if os.Getenv("BP_WSSMUX_RECOVERY_NETEM") == "1" {
		_, rawPort, err := net.SplitHostPort(proxyAddr)
		if err != nil {
			t.Fatal(err)
		}
		pathPort, err := strconv.Atoi(rawPort)
		if err != nil {
			t.Fatal(err)
		}
		setupWSMuxNetem(t, pathPort)
	}
}

func TestWSSMuxRecoversAfterFullPathCut(t *testing.T) {
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "wssmux-full-path-recovery-test-token"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	path := newControlledPath(t, server.BindAddr)
	setupWSSMuxRecoveryPath(t, path.addr)
	client := baseClientConfig("wssmux", path.addr, token, nil)
	const pool = 4
	client.ConnectionPool, client.WSMuxMaxSessions = pool, pool
	tun := runPair(t, server, client, entryPort, tunnelPort)
	collector := &metrics.Collector{}
	waitForPool := func() {
		waitWSSMuxRecoveryCondition(t, 12*time.Second, "WSSMux control and data pool", func() bool {
			admission := collector.Snapshot().WSMuxAdmission
			return admission != nil && admission.Carriers == pool && len(path.transferred()) == pool+1
		})
	}
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	waitForPool()

	for cycle := range 2 {
		payload := randomPayload(t, 64<<10)
		user, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = user.Close() })
		if err := wssmuxRecoveryEcho(user, payload); err != nil {
			t.Fatalf("partition %d: established stream before path loss: %v", cycle+1, err)
		}
		path.cut()
		waitWSSMuxRecoveryCondition(t, 5*time.Second, "old WSSMux carriers to close", func() bool {
			admission := collector.Snapshot().WSMuxAdmission
			return admission != nil && admission.Carriers == 0 && len(path.transferred()) == 0
		})
		wssmuxWaitForClosedUser(t, user)
		_ = user.Close()

		restored := time.Now()
		path.mu.Lock()
		path.blocked = false
		path.mu.Unlock()
		waitForPool()
		if err := tun.roundTrip(payload); err != nil {
			t.Fatalf("partition %d: new stream could not carry traffic after recovery: %v", cycle+1, err)
		}
		t.Logf("partition %d: restored the pool and verified fresh traffic in %s", cycle+1, time.Since(restored).Round(time.Millisecond))
	}
}

func TestWSSMuxLiveEndpointFailover(t *testing.T) {
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "wssmux-live-endpoint-failover-test-token"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	primary := newControlledPath(t, server.BindAddr)
	backupBind := "127.0.0.1:0"
	if secondLoopbackAvailable(t) {
		// Use the same port on a different IP, so a failed route cannot
		// be recovered simply by dialing another port at the old address.
		_, port, err := net.SplitHostPort(primary.addr)
		if err != nil {
			t.Fatal(err)
		}
		backupBind = net.JoinHostPort("127.0.0.2", port)
	}
	backup := newControlledPathOn(t, server.BindAddr, "tcp4", backupBind)
	setupWSSMuxRecoveryPath(t, primary.addr)
	client := baseClientConfig("wssmux", primary.addr, token, []string{backup.addr})
	const pool = 4
	client.ConnectionPool, client.WSMuxMaxSessions = pool, pool
	tun := runPair(t, server, client, entryPort, tunnelPort)
	collector := &metrics.Collector{}
	waitForPool := func(path *controlledPath) {
		waitWSSMuxRecoveryCondition(t, 12*time.Second, "control and data pool on "+path.addr, func() bool {
			admission := collector.Snapshot().WSMuxAdmission
			return admission != nil && admission.Carriers == pool && len(path.transferred()) == pool+1
		})
	}
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	waitForPool(primary)
	if got := len(backup.transferred()); got != 0 {
		t.Fatalf("%d carriers reached the backup before the failover", got)
	}
	payload := randomPayload(t, 64<<10)
	if err := tun.roundTrip(payload); err != nil {
		t.Fatalf("primary path could not carry traffic: %v", err)
	}

	cut := time.Now()
	primary.cut()
	waitForPool(backup)
	if err := tun.roundTrip(payload); err != nil {
		t.Fatalf("backup path could not carry traffic: %v", err)
	}
	if got := len(primary.transferred()); got != 0 {
		t.Fatalf("%d carriers remain on the unavailable primary", got)
	}
	t.Logf("backup replaced the full pool and verified fresh traffic in %s", time.Since(cut).Round(time.Millisecond))
}

func TestWSSMuxSteersFreshTrafficAwayFromAnOpenBulkStream(t *testing.T) {
	backend := startEchoBackend(t)
	tunnelPort, entryPort := freePort(t), freePort(t)
	const token = "wssmux-open-bulk-stream-steering-token"
	server := baseServerConfig("wssmux", tunnelPort, entryPort, backend.addr, token)
	path := newControlledPath(t, server.BindAddr)
	setupWSSMuxRecoveryPath(t, path.addr)
	client := baseClientConfig("wssmux", path.addr, token, nil)
	client.ConnectionPool, client.WSMuxMaxSessions = 2, 2
	tun := runPair(t, server, client, entryPort, tunnelPort)
	if err := tun.waitReady(tunnelReadyTimeout); err != nil {
		t.Fatal(err)
	}
	collector := metrics.NewCollector("", "", "", "", nil, nil)
	waitWSSMuxRecoveryCondition(t, 5*time.Second, "two admitted data carriers and a control connection", func() bool {
		stats := collector.Snapshot().WSMuxAdmission
		return len(path.transferred()) == 3 && stats != nil && stats.Carriers == 2
	})
	open := func() net.Conn {
		user, err := net.DialTimeout("tcp", tun.Entry, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { user.Close() })
		return user
	}
	bulkUser := open()
	bulk := randomPayload(t, 128<<10)
	bulkCarrier := wssmuxEchoCarrier(t, path, bulkUser, bulk)
	for range 2 {
		if got := wssmuxEchoCarrier(t, path, bulkUser, bulk); got != bulkCarrier {
			t.Fatal("established bulk user changed data carriers")
		}
	}
	short := randomPayload(t, 4<<10)
	sibling := wssmuxEchoCarrier(t, path, open(), short)
	if sibling == bulkCarrier {
		t.Fatal("ready sibling did not serve the short request during bulk activity")
	}
	// The bulk carrier is now older in readiness order. Wait out the
	// adapter's recent-frame hint so only the established stream counts.
	time.Sleep(200 * time.Millisecond)
	if got := wssmuxEchoCarrier(t, path, open(), short); got != sibling {
		t.Fatal("fresh traffic returned to the older carrier with an open bulk stream")
	}
	if got := wssmuxEchoCarrier(t, path, bulkUser, bulk); got != bulkCarrier {
		t.Fatal("new admission moved the established bulk stream")
	}
}

func wssmuxEchoCarrier(t *testing.T, path *controlledPath, user net.Conn, payload []byte) net.Conn {
	t.Helper()
	before := path.transferred()
	if err := wssmuxRecoveryEcho(user, payload); err != nil {
		t.Fatal(err)
	}
	var carrier net.Conn
	// The proxy records bytes after the socket write returns. The echo
	// can reach the user before the proxy is scheduled to publish that count.
	waitWSSMuxRecoveryCondition(t, time.Second, "data carrier for the verified reply", func() bool {
		for conn, transferred := range path.transferred() {
			if transferred-before[conn] >= int64(len(payload)/2) {
				if carrier != nil {
					t.Fatal("a single reply was attributed to multiple carriers")
				}
				carrier = conn
			}
		}
		return carrier != nil
	})
	return carrier
}

func waitWSSMuxRecoveryCondition(t *testing.T, timeout time.Duration, label string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", label)
}

const wssmuxEchoTimeout = 2 * time.Second

func wssmuxWaitForClosedUser(t *testing.T, user net.Conn) {
	t.Helper()
	if err := user.SetReadDeadline(time.Now().Add(wssmuxEchoTimeout)); err != nil {
		t.Fatal(err)
	}
	var scratch [1]byte
	_, err := user.Read(scratch[:])
	var timeout net.Error
	if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("user on the cut carrier did not close: %v", err)
	}
}

func wssmuxRecoveryEcho(conn net.Conn, payload []byte) error {
	return wssmuxEchoWithin(conn, payload, wssmuxEchoTimeout)
}

func wssmuxEchoWithin(conn net.Conn, payload []byte, timeout time.Duration) error {
	return wssmuxEchoObserved(conn, payload, timeout, nil)
}

func wssmuxEchoObserved(conn net.Conn, payload []byte, timeout time.Duration, onReplyError func([]byte, int, error)) error {
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if n, err := io.Copy(conn, bytes.NewReader(payload)); err != nil {
		return fmt.Errorf("wrote %d of %d bytes: %w", n, len(payload), err)
	}
	reply := make([]byte, len(payload))
	if n, err := io.ReadFull(conn, reply); err != nil {
		if onReplyError != nil {
			onReplyError(reply, n, err)
		}
		return fmt.Errorf("read %d of %d reply bytes: %w", n, len(payload), err)
	}
	if !bytes.Equal(payload, reply) {
		return fmt.Errorf("echo mismatch after transferring %d bytes", len(payload))
	}
	return nil
}
