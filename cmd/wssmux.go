package cmd

import (
	"bytes"
	"cmp"
	"context"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
	transport "github.com/backpack/backpack/internal/server/transport"
	"github.com/backpack/backpack/internal/utils/network"
	utls "github.com/refraction-networking/utls"
)

var errUseGo = errors.New("Rust worker unavailable")

// Each worker belongs to a single validated configuration generation. Keep
// credentials off argv and out of the environment, including generated keys.
type rustPlan struct {
	hubs              []rustHub
	active            int
	routing           *rustRouting
	role, token, addr string
	env               []string
	retry             time.Duration
	probe             *network.WSSClientOptions
	generate          bool
}

func (p *rustPlan) set(k string, v any) { p.env = append(p.env, fmt.Sprint("W7_", k, "=", v)) }

func planWSSMux(cfg *config.Config, role string, dualStack func() bool) (*rustPlan, string) {
	s, c := &cfg.Server, &cfg.Client
	p := &rustPlan{role: role, retry: time.Second}
	p.set("ADMIN", 1)
	p.set("WORKERS", 3)
	var version, half, sessions, frame, recv, stream int
	var simple bool
	if role == "server" {
		if s.Transport != config.WSSMUX {
			return nil, ""
		}
		if len(s.FallbackTransports) > 0 || s.MPTCP || s.MPTCPRequired || s.ACMEDomain != "" || s.ForwardsUDP() ||
			s.Sniffer || s.PPROF || s.BandwidthMbps != 0 || s.SOPinTCP || s.MSS != 0 {
			return nil, "server requires Go transport features"
		}
		rules, err := transport.WSSMuxTCPMappings(s.Ports)
		if err != nil {
			return nil, err.Error()
		}
		p.addr = s.BindAddr
		if strings.HasPrefix(p.addr, ":") {
			p.addr = "[::]" + p.addr
		}
		if _, err := netip.ParseAddrPort(p.addr); err != nil {
			return nil, "non-literal bind address"
		}
		// Rust binds [::] with the kernel default IPV6_V6ONLY. Let Go
		// choose the address family if that would lose IPv4 clients.
		wildcard := strings.HasPrefix(p.addr, "[::]:")
		for _, rule := range rules {
			wildcard = wildcard || strings.HasPrefix(rule, "[::]:")
		}
		if wildcard && !dualStack() {
			return nil, "wildcard listener requires Go address selection"
		}
		if s.MaxConnections < 0 || s.MaxConnections > 65536 || s.MuxCon > 65536 {
			return nil, "admission limits"
		}
		if (s.TLSCertFile == "") != (s.TLSKeyFile == "") {
			return nil, "incomplete certificate pair"
		}
		p.token, version, half, sessions, simple = s.Token, s.MuxVersion, s.HalfCloseTimeout, s.WSSMuxMaxSessions, s.SimpleAuth
		frame, recv, stream = s.MaxFrameSize, s.MaxReceiveBuffer, s.MaxStreamBuffer
		if sessions == 0 {
			sessions = 1024
		}
		p.set("MAP", strings.Join(rules, ";"))
		p.set("PER", s.MuxCon)
		limit := s.MaxConnections
		if limit == 0 {
			limit = 65536
		}
		p.set("LIMIT", limit)
		if s.ProxyProtocol {
			p.set("PROXY", 1)
		}
		p.generate = s.TLSCertFile == ""
		if !p.generate {
			p.set("CERT", s.TLSCertFile)
			p.set("KEY", s.TLSKeyFile)
		}
	} else {
		if c.Transport != config.WSSMUX {
			return nil, ""
		}
		if len(c.FallbackTransports) > 0 ||
			c.WSSAllowLegacyServer || c.Proxy != "" || c.Interface != "" ||
			c.LocalAddr != "" || c.SOMark != 0 || c.MPTCP || c.MPTCPRequired || c.MSS != 0 || c.SOPinTCP ||
			c.Sniffer || c.PPROF || c.AggressivePool {
			return nil, "client requires Go transport features"
		}
		p.token, version, half, sessions, simple = c.Token, c.MuxVersion, c.HalfCloseTimeout, c.WSMuxMaxSessions, c.SimpleAuth
		frame, recv, stream = c.MaxFrameSize, c.MaxReceiveBuffer, c.MaxStreamBuffer
		pool := c.EffectiveConnectionPool()
		if pool > 1024 {
			return nil, "pool size"
		}
		if sessions == 0 {
			sessions = min(1024, 32*pool)
		}
		p.set("POOL", pool)
		p.set("LIMIT", 65536)
		p.set("PER", 65536)
		p.retry = time.Duration(c.RetryInterval) * time.Second
		if c.DialTimeout > 86400 {
			return nil, "custom dial timeout"
		}
		p.set("DIAL", c.DialTimeout)
		addresses := append([]string{c.RemoteAddr}, c.FallbackAddrs...)
		p.routing = newRustRouting(c, addresses)
		for _, addr := range addresses {
			host, port, err := net.SplitHostPort(addr)
			if err != nil || host == "" {
				return nil, "invalid hub address"
			}
			route := c.WSSMuxRoutes[addr]
			name := cmp.Or(route.ServerName, c.WSSServerName)
			if name == "" {
				name = host
			}
			if edge := cmp.Or(route.EdgeIP, c.EdgeIP); edge != "" {
				addr = net.JoinHostPort(edge, port)
			}
			p.hubs = append(p.hubs, rustHub{addr, name})
		}
		// Go augments the system roots with the configured PEM. The
		// standalone Rust CA store only contains roots from that file.
		if c.WSSCAFile != "" || simple {
			return nil, "system CA selection"
		}
		p.selectHub(0)
	}
	if frame < 1 || frame > 65536 || recv < 1 || recv > 2147483647 || stream < 1 || stream > recv {
		return nil, "custom mux buffers"
	}
	if sessions < 1 || sessions > 1024 || half < 0 || half > 86400 {
		return nil, "custom session or half-close limits"
	}
	if len(p.token) == 0 || len(p.token) > 4096 || strings.IndexFunc(p.token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return nil, "token encoding"
	}
	if simple {
		p.set("MODE", "simple")
	}
	if version != network.MuxVersionAuto {
		p.set("VERSION", version)
	}
	p.set("SESSIONS", sessions)
	p.set("HALF", half)
	p.set("FRAME", frame)
	p.set("RECV", recv)
	p.set("STREAM", stream)
	return p, ""
}

type rustHub struct {
	addr, name string
}

// Each managed client exits on control loss. Advance even if the previous
// probe succeeded but the worker could not establish its control channel.
func (p *rustPlan) selectHub(index int) {
	p.active = index
	hub := p.hubs[index]
	p.addr = hub.addr
	p.probe = &network.WSSClientOptions{ServerName: hub.name, HTTP11Only: true}
}

// peerLeaf obtains the certificate only after WebSocketDialer has checked both
// the TLS-exporter server proof and the probe response. A raw TLS dial would
// not establish the identity of a self-signed peer.
func (p *rustPlan) peerLeaf(ctx context.Context) ([]byte, string, error) {
	conn, err := network.WebSocketDialer(ctx, nil, p.addr, "", network.WSProbePath, 10*time.Second, 0, true, p.token, config.WSSMUX, false, 1, 0, 0, 0, p.probe)
	if err != nil {
		return nil, "", fmt.Errorf("authenticated WSSMux probe failed")
	}
	defer conn.Close()
	socket := conn.UnderlyingConn()
	for range 8 {
		if tls, ok := socket.(*utls.UConn); ok {
			state := tls.ConnectionState()
			if len(state.PeerCertificates) > 0 {
				return state.PeerCertificates[0].Raw, socket.RemoteAddr().String(), nil
			}
			break
		}
		wrap, ok := socket.(interface{ UnderlyingConn() net.Conn })
		if !ok {
			break
		}
		socket = wrap.UnderlyingConn()
	}
	return nil, "", fmt.Errorf("missing authenticated WSSMux certificate")
}

func (p *rustPlan) inputs(ctx context.Context) ([]string, []byte, error) {
	var b bytes.Buffer
	field := func(data []byte) { b.Write(binary.BigEndian.AppendUint32(nil, uint32(len(data)))); b.Write(data) }
	field([]byte(p.token))
	addr := p.addr
	env := p.env
	if p.generate {
		cert, err := network.GenerateSelfSigned("localhost")
		if err != nil {
			return nil, nil, err
		}
		key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		if err != nil {
			return nil, nil, err
		}
		field(cert.Certificate[0])
		field(key)
	} else if p.probe != nil {
		leaf, peer, err := p.peerLeaf(ctx)
		if err != nil {
			return nil, nil, err
		}
		field(leaf)
		addr = peer
		if p.routing != nil {
			env = append(env, fmt.Sprintf("W7_ROUTING=%d", p.active))
			p.routing.initial = p.routeTable(ctx, p.active)
			field([]byte(p.routing.initial))
		}
		env = append(env, "W7_NAME="+p.probe.ServerName)
	}
	return append(env, "W7_HUB="+addr), b.Bytes(), nil
}

// workerStatus receives stdout from one supervised worker. Ignore diagnostics
// and discard oversized lines in full, even across os/exec copy boundaries.
type workerStatus struct {
	line [128]byte
	n    int
}

func (w *workerStatus) Write(p []byte) (int, error) {
	for _, b := range p {
		if b != '\n' {
			if w.n < len(w.line) {
				w.line[w.n] = b
				w.n++
			}
			continue
		}
		if w.n < len(w.line) {
			line := string(w.line[:w.n])
			if line == "DISCONNECTED" {
				metrics.ClearPeer()
			} else if addr, ok := strings.CutPrefix(line, "PEER "); ok {
				if peer, err := netip.ParseAddrPort(addr); err == nil && peer.Port() != 0 {
					metrics.ReportPeer(peer.String())
				}
			}
		}
		w.n = 0
	}
	return len(p), nil
}

func (p *rustPlan) serve(ctx context.Context, worker *os.File) error {
	metrics.ClearPeer()
	// Wait drains stdout before returning, including on an unexpected exit.
	defer metrics.ClearPeer()
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	env, secret, err := p.inputs(setup)
	cancel()
	if err != nil {
		return err
	}
	defer clear(secret)
	proc := exec.CommandContext(ctx, "/proc/self/fd/3", p.role, "--supervised")
	proc.ExtraFiles = []*os.File{worker}
	proc.Env = env
	proc.Stdout, proc.Stderr = &workerStatus{}, os.Stderr
	stdin, err := proc.StdinPipe()
	if err != nil {
		return err
	}
	defer stdin.Close()
	// EOF requests cooperative cancellation. WaitDelay bounds shutdown if
	// the worker cannot drain its tasks before a reload.
	proc.Cancel = func() error { return stdin.Close() }
	proc.WaitDelay = 5 * time.Second
	if err = proc.Start(); err != nil {
		return fmt.Errorf("%w: start: %w", errUseGo, err)
	}
	_, writeErr := stdin.Write(secret)
	clear(secret)
	if writeErr != nil {
		_ = stdin.Close()
	}
	if writeErr == nil && p.routing != nil {
		stop := p.watchRoutes(ctx, stdin)
		defer stop()
	}
	if err = proc.Wait(); err != nil {
		return err
	}
	return writeErr
}

func runRustWSSMux(ctx context.Context, cfg *config.Config, role string) bool {
	p, reason := planWSSMux(cfg, role, workerDualStack)
	if p == nil && reason == "" {
		return false
	}
	if os.Getenv("BP_WSSMUX_ENGINE") == "go" {
		reason = "operator override"
	}
	if reason == "" && len(rustWorker) == 0 {
		reason = "Go-only build"
	}
	if reason != "" {
		logger.Infof("wssmux engine=go (%s)", reason)
		return false
	}
	worker, err := openRustWorker()
	if err != nil {
		logger.Errorf("wssmux engine=go (Rust worker unavailable: %v)", err)
		return false
	}
	defer worker.Close()
	logger.Infof("wssmux engine=rust role=%s", role)
	hub := 0
	for ctx.Err() == nil {
		err := p.serve(ctx, worker)
		if ctx.Err() != nil {
			break
		}
		if errors.Is(err, errUseGo) {
			logger.Warnf("wssmux engine=go (%v)", err)
			return false
		}
		if err != nil {
			logger.Warnf("wssmux Rust worker: %v", err)
		}
		if len(p.hubs) > 1 {
			hub = (hub + 1) % len(p.hubs)
			p.selectHub(hub)
			logger.Infof("wssmux Rust retrying endpoint %d/%d", hub+1, len(p.hubs))
		}
		select {
		case <-ctx.Done():
		case <-time.After(p.retry):
		}
	}
	return true
}
