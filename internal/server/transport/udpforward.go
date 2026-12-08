package transport

import (
	"context"
	"io"
	"math"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
	"github.com/sirupsen/logrus"
)

// Forwarded UDP, for every transport.
//
// A forwarded port used to mean a TCP listener and nothing else. Only the plain
// TCP transport could carry datagrams, only behind accept_udp, and it did it
// with its own private copy of the logic — so a tunnel on tcpmux, ws, wss,
// wsmux, kcp or quic simply never bound the UDP port. Nothing said so. The
// datagrams were refused by the kernel, and the operator saw a forwarded port
// where TCP worked and UDP did not, which is what Xray, 3x-ui and Shadowsocks
// users kept running into.
//
// The fix is this file: one UDP forwarder, and each flow presented as an
// ordinary net.Conn. Every transport already knows how to pair a net.Conn with
// a tunnel connection and pipe the two together — that is exactly what it does
// for TCP — so handing it a datagram flow wearing the same shape means
// forwarded UDP works everywhere without a second implementation of the
// pairing, the limits, the metrics or the teardown.
//
// The wire format is network.WriteDatagram/ReadDatagram: two bytes of length,
// then the payload. udpFlow.Read produces it and udpFlow.Write consumes it, so
// the bytes between the two ends are frames however the transport chunks them.

// udpIdleTimeout is how long a flow with no traffic in either direction is
// kept. UDP has no close, so the only way a flow ends is by going quiet: this
// is the NAT-style mapping lifetime, and it has to outlast the gaps a real
// protocol leaves. 60s covers a DNS exchange many times over and sits inside
// the 30-120s most home routers use for their own UDP mappings, so a peer that
// keeps its side alive keeps ours alive too.
const udpIdleTimeout = 60 * time.Second

// WSSMux also limits retained queue storage. This fits 256 buffers in the
// 2 KiB class used for typical MTU-sized datagrams, or a smaller jumbo burst.
const wssMuxUDPQueueBytes = 512 << 10

// Cap the amount of already queued data one WSSMux read can gather. Leave
// room for the smux and WebSocket headers in one full-size TLS record.
const (
	udpReadBatchDatagrams = 8
	udpReadBatchBytes     = 16<<10 - 16
)

// udpForwarder owns one UDP socket on a forwarded port and the flows on it.
type udpForwarder struct {
	conn   *net.UDPConn
	logger *logrus.Logger
	// target is the address on the far side, already marked as UDP.
	target string

	batchReads   bool
	queueBytes   int
	replyControl []byte // reusable by the port reader when packet info is enabled

	mu        sync.Mutex
	flows     map[udpFlowKey]*udpFlow
	retiring  map[*udpFlow]struct{} // replaced flows whose cleanup is still running
	closed    bool
	closeOnce sync.Once
}

// newUDPForwarder binds the UDP side of a forwarded port.
//
// A failure here is reported and nothing else: it must not be fatal. The port
// may well be taken on UDP by something unrelated while TCP is free, and
// killing the whole server — every other tunnel port with it — over one
// unavailable datagram socket is a far worse outcome than the one forwarded
// port not carrying UDP.
func newUDPForwarder(logger *logrus.Logger, localAddr, remoteAddr string) (*udpForwarder, error) {
	addr, err := net.ResolveUDPAddr("udp", localAddr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	fw := &udpForwarder{
		conn:   conn,
		logger: logger,
		target: network.MarkUDP(remoteAddr),
		flows:  make(map[udpFlowKey]*udpFlow),
	}
	if conn.LocalAddr().(*net.UDPAddr).IP.IsUnspecified() {
		fw.replyControl, err = enableUDPReplyPaths(conn)
		if err != nil {
			logger.Warnf("could not preserve the local reply address on UDP port %s: %v", conn.LocalAddr(), err)
		}
	}
	return fw, nil
}

// startUDPForward binds the UDP side of a forwarded port and reads from it
// until the context ends, handing each new source address to admit as a
// net.Conn. admit returns false when the transport cannot take the flow right
// now — its channel is full, or the tunnel's connection limit is reached — and
// the flow is then dropped whole, so the next datagram from that address starts
// a fresh attempt.
//
// That last part is the difference between a busy moment and a dead flow. The
// implementation this replaces recorded the new source address before offering
// it, and left the record behind when the offer failed; every later datagram
// from that address was filed against a flow no goroutine was reading, so one
// full channel silenced that peer until the service was restarted.
func startUDPForward(ctx context.Context, logger *logrus.Logger, localAddr, remoteAddr string, batchReads bool, queueBytes int,
	admit func(conn net.Conn, target string) bool) {
	if ctx.Err() != nil {
		return
	}

	fw, err := newUDPForwarder(logger, localAddr, remoteAddr)
	if err != nil {
		logger.Warnf("could not open forwarded UDP port %s: %v", localAddr, err)
		return
	}
	fw.batchReads = batchReads
	fw.queueBytes = queueBytes
	logger.Infof("UDP listener started successfully, listening on address: %s", fw.conn.LocalAddr())
	defer closeListenerOnCancel(ctx, fw)()

	go fw.reap(ctx)
	fw.run(admit)
}

// run reads datagrams and routes each one to its flow.
func (fw *udpForwarder) run(admit func(conn net.Conn, target string) bool) {
	buf := make([]byte, network.MaxDatagram)
	for {
		n, key, err := fw.readDatagram(buf)
		if err != nil {
			fw.mu.Lock()
			closed := fw.closed
			fw.mu.Unlock()
			if closed {
				return
			}
			fw.logger.Errorf("failed to read from UDP listener %s: %v", fw.conn.LocalAddr(), err)
			continue
		}

		if !fw.deliver(key, buf[:n], admit) {
			return
		}
	}
}

// Include the local reply address so packets from one peer to two local IPs
// have independent flows and each reply uses the IP that received the packet.
type udpFlowKey struct {
	peer  netip.AddrPort
	reply udpReplyPath
}

type udpReplyPath struct {
	source  netip.Addr
	ifIndex uint32 // needed for link-local IPv6 addresses
}

func (fw *udpForwarder) readDatagram(buf []byte) (int, udpFlowKey, error) {
	if fw.replyControl == nil {
		n, peer, err := fw.conn.ReadFromUDPAddrPort(buf)
		return n, udpFlowKey{peer: peer}, err
	}
	n, oobn, _, peer, err := fw.conn.ReadMsgUDPAddrPort(buf, fw.replyControl)
	key := udpFlowKey{peer: peer}
	if err == nil {
		key.reply = parseUDPReplyPath(fw.replyControl[:oobn], peer.Addr().Unmap().Is4())
	}
	return n, key, err
}

// deliver passes the datagram to the current flow or admits a replacement.
// A closed flow can remain in the map while it finishes cleaning up.
func (fw *udpForwarder) deliver(key udpFlowKey, payload []byte, admit func(net.Conn, string) bool) bool {
	var closed *udpFlow
	for {
		fw.mu.Lock()
		if fw.closed {
			fw.mu.Unlock()
			return false
		}
		// The value key preserves IPv6 zones without formatting the address.
		flow, known := fw.flows[key]
		if known && flow == closed {
			if fw.retiring == nil {
				fw.retiring = make(map[*udpFlow]struct{})
			}
			fw.retiring[flow] = struct{}{}
			known = false
		}
		if !known {
			flow = newUDPFlow(fw, key)
			fw.flows[key] = flow
		}
		fw.mu.Unlock()

		// Queue the opening datagram before admitting a new stream.
		if !flow.deliver(payload) {
			closed = flow
			continue
		}
		if !known && !admit(flow, fw.target) {
			fw.logger.Warnf("could not start a UDP flow from %s — dropping it; the next packet will try again", key.peer)
			flow.Close()
		}
		return true
	}
}

// reap closes flows that have gone quiet in both directions.
func (fw *udpForwarder) reap(ctx context.Context) {
	ticker := time.NewTicker(udpIdleTimeout / 4)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			fw.mu.Lock()
			var stale []*udpFlow
			for _, f := range fw.flows {
				if f.isIdleAt(now, f.lastSeen.Load()) {
					stale = append(stale, f)
				}
			}
			fw.mu.Unlock()
			for _, f := range stale {
				f.closeIfIdle(now)
			}
		}
	}
}

func (fw *udpForwarder) close() {
	_ = fw.Close()
}

// Close waits for the socket and its flows, even when another closer started
// shutdown. The listener owner must not release its port earlier than this.
func (fw *udpForwarder) Close() error {
	fw.closeOnce.Do(func() {
		fw.mu.Lock()
		fw.closed = true
		flows := make([]*udpFlow, 0, len(fw.flows)+len(fw.retiring))
		for _, f := range fw.flows {
			flows = append(flows, f)
		}
		for f := range fw.retiring {
			flows = append(flows, f)
		}
		fw.mu.Unlock()
		// Interrupt any reply writer before waiting for a flow's write lock.
		_ = fw.conn.Close()
		for _, f := range flows {
			f.Close()
		}
	})
	return nil
}

func (fw *udpForwarder) forget(key udpFlowKey, f *udpFlow) {
	fw.mu.Lock()
	// Only if it is still the same flow: a peer that came back after a reap
	// has a newer one under this key, and removing that would strand it.
	if fw.flows[key] == f {
		delete(fw.flows, key)
	}
	delete(fw.retiring, f)
	fw.mu.Unlock()
}

// udpFlow is everything arriving from one source address on a forwarded UDP
// port, dressed as a net.Conn so a transport can pair it with a tunnel
// connection exactly as it pairs an accepted TCP connection.
//
// Read yields those datagrams framed; Write takes framed datagrams from the
// tunnel and sends them back to the source. Both are called by the generic
// relay, which knows nothing about datagrams.
type udpFlow struct {
	fwd          *udpForwarder
	peer         *net.UDPAddr
	key          udpFlowKey
	replyControl []byte // marshaled once for this flow

	in         chan []byte   // used by transports without a WSSMux queue budget
	queueReady chan struct{} // present when the flow uses a growing queue
	queue      udpFrameQueue // protected by queueMu
	done       chan struct{}
	once       sync.Once

	queueMu       sync.Mutex
	cancelPacing  context.CancelFunc // protected by queueMu
	readMu        sync.Mutex
	writeMu       sync.Mutex
	pendingFrame  []byte
	started       time.Time    // elapsed idle time uses the monotonic clock
	lastSeen      atomic.Int64 // nanoseconds since started, or udpFlowClosing
	bufferedBytes atomic.Int32 // backing storage of queued and partially read frames

	// pending holds the tail of a frame a short Read could not finish.
	pending []byte
	// The reassembly state for Write: the tunnel hands over arbitrary chunks,
	// so a frame may arrive across several calls, or several frames in one.
	hdr  [2]byte
	hdrN int
	body []byte
	want int
}

func newUDPFlow(fw *udpForwarder, key udpFlowKey) *udpFlow {
	flow := &udpFlow{
		fwd:          fw,
		peer:         net.UDPAddrFromAddrPort(key.peer),
		key:          key,
		replyControl: key.reply.controlMessage(),
		done:         make(chan struct{}),
		started:      time.Now(),
	}
	if fw.queueBytes > 0 || fw.batchReads {
		flow.queueReady = make(chan struct{}, 1)
	} else {
		flow.in = make(chan []byte, udpFlowQueue)
	}
	return flow
}

const udpFlowClosing = math.MinInt64

func (f *udpFlow) isIdleAt(now time.Time, seen int64) bool {
	return seen != udpFlowClosing && time.Duration(seen) < now.Sub(f.started)-udpIdleTimeout
}

// Claim retirement only while the observed activity is still current.
func (f *udpFlow) closeIfIdle(now time.Time) {
	seen := f.lastSeen.Load()
	if f.isIdleAt(now, seen) && f.lastSeen.CompareAndSwap(seen, udpFlowClosing) {
		f.fwd.logger.Debugf("closing idle UDP flow from %s", f.peer)
		f.Close()
	}
}

func (f *udpFlow) touch() bool {
	now := time.Since(f.started).Nanoseconds()
	for seen := f.lastSeen.Load(); seen != udpFlowClosing; seen = f.lastSeen.Load() {
		if now <= seen || f.lastSeen.CompareAndSwap(seen, now) {
			return true
		}
	}
	return false
}

// deliver returns false once the flow is closed so the caller can retry.
// A full queue drops the datagram without blocking the shared port reader.
func (f *udpFlow) deliver(payload []byte) bool {
	f.queueMu.Lock()
	defer f.queueMu.Unlock()
	if !f.touch() {
		return false
	}
	queued := len(f.in)
	if f.queueReady != nil {
		queued = f.queue.size
	}
	if queued == udpFlowQueue {
		return true
	}
	frameSize := 2 + len(payload)
	if f.fwd.queueBytes > 0 {
		capacity := network.DatagramBufferCapacity(frameSize)
		if int(f.bufferedBytes.Load())+capacity > f.fwd.queueBytes {
			return true
		}
		// The reader can only subtract while the producer holds queueMu.
		// Account for the buffer before publishing it to the reader.
		f.bufferedBytes.Add(int32(capacity))
	}
	frame := network.GetDatagramBuffer(frameSize)
	frame[0] = byte(len(payload) >> 8)
	frame[1] = byte(len(payload))
	copy(frame[2:], payload)
	if f.queueReady != nil {
		f.queue.push(frame)
		if queued == 0 {
			select {
			case f.queueReady <- struct{}{}:
			default:
			}
		}
	} else {
		f.in <- frame
	}
	return true
}

func (f *udpFlow) waitForFrame() []byte {
	if f.queueReady == nil {
		select {
		case frame := <-f.in:
			return frame
		case <-f.done:
			return nil
		}
	}
	for {
		f.queueMu.Lock()
		frame := f.queue.pop()
		f.queueMu.Unlock()
		if frame != nil {
			return frame
		}
		select {
		case <-f.queueReady:
		case <-f.done:
			return nil
		}
	}
}

func (f *udpFlow) queuedFrames() int {
	if f.queueReady == nil {
		return len(f.in)
	}
	f.queueMu.Lock()
	defer f.queueMu.Unlock()
	return f.queue.size
}

func (f *udpFlow) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	f.readMu.Lock()
	defer f.readMu.Unlock()
	select {
	case <-f.done:
		return 0, io.EOF
	default:
	}
	if len(f.pending) == 0 {
		frame := f.waitForFrame()
		if frame == nil {
			return 0, io.EOF
		}
		f.pendingFrame = frame
		f.pending = frame
	}
	n := f.consumeFrame(p)
	if f.fwd.batchReads && len(f.pending) == 0 {
		limit := min(len(p), udpReadBatchBytes)
		// Take only frames already queued so a lone datagram leaves immediately.
		queued := min(f.queuedFrames(), udpReadBatchDatagrams-1)
		for i := 0; i < queued && n < limit; i++ {
			f.queueMu.Lock()
			frame := f.queue.pop()
			f.queueMu.Unlock()
			if frame == nil {
				break // Close detached the remaining frames.
			}
			f.pendingFrame, f.pending = frame, frame
			if len(f.pending) > limit-n {
				break // start this frame on the next read
			}
			n += f.consumeFrame(p[n:limit])
		}
	}
	f.touch()
	return n, nil
}

func (f *udpFlow) consumeFrame(p []byte) int {
	n := copy(p, f.pending)
	f.pending = f.pending[n:]
	if len(f.pending) == 0 {
		f.releaseFrame(f.pendingFrame)
		f.pendingFrame = nil
	}
	return n
}

func (f *udpFlow) releaseFrame(frame []byte) {
	network.PutDatagramBuffer(frame)
	if f.fwd.queueBytes > 0 && frame != nil {
		f.bufferedBytes.Add(-int32(cap(frame)))
	}
}

// Write reassembles framed datagrams out of whatever the tunnel hands over and
// sends each completed one back to the source address.
func (f *udpFlow) Write(p []byte) (int, error) {
	const retainedReplyBytes = 2 << 10
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	total := len(p)
	for len(p) > 0 {
		select {
		case <-f.done:
			return total - len(p), net.ErrClosed
		default:
		}

		if f.hdrN < 2 {
			n := copy(f.hdr[f.hdrN:], p)
			f.hdrN += n
			p = p[n:]
			if f.hdrN < 2 {
				break
			}
			f.want = int(f.hdr[0])<<8 | int(f.hdr[1])
		}
		if len(f.body) == 0 && len(p) >= f.want {
			// UDPConn.WriteTo consumes the payload before returning. A
			// complete frame needs no intermediate reassembly buffer.
			payload := p[:f.want]
			p = p[f.want:]
			if err := f.send(payload); err != nil {
				// Keep the consumed frame available if the caller retries,
				// without retaining the caller's write buffer.
				f.body = append(f.body, payload...)
				return total - len(p), err
			}
			f.hdrN, f.want = 0, 0
			continue
		}
		if len(p) == 0 {
			break
		}
		if len(f.body) == 0 && cap(f.body) < f.want {
			if f.want > retainedReplyBytes {
				f.body = network.GetDatagramBuffer(f.want)[:0]
			} else {
				f.body = make([]byte, 0, f.want)
			}
		}

		need := f.want - len(f.body)
		if need > len(p) {
			need = len(p)
		}
		f.body = append(f.body, p[:need]...)
		p = p[need:]
		if len(f.body) == f.want {
			if err := f.send(f.body); err != nil {
				return total - len(p), err
			}
			f.hdrN, f.want = 0, 0
			// Keep room for small replies. A large fragmented packet
			// needs its buffer only until the UDP socket accepts it.
			if cap(f.body) > retainedReplyBytes {
				f.releaseReplyBuffer()
			} else {
				f.body = f.body[:0]
			}
		}
	}
	return total, nil
}

// releaseReplyBuffer requires writeMu. The next borrower can write immediately.
func (f *udpFlow) releaseReplyBuffer() {
	body := f.body
	f.body = nil
	network.PutDatagramBuffer(body)
}

// send puts one datagram back on the wire, from the forwarded port itself so
// the source sees the reply coming from the address it sent to.
func (f *udpFlow) send(payload []byte) error {
	if !f.touch() {
		return net.ErrClosed
	}
	if f.replyControl != nil {
		_, _, err := f.fwd.conn.WriteMsgUDPAddrPort(payload, f.replyControl, f.key.peer)
		return err
	}
	_, err := f.fwd.conn.WriteToUDPAddrPort(payload, f.key.peer)
	return err
}

// Idle expiration closes the flow directly, including any wait in its limiter.
func (f *udpFlow) bindPacingCancel(cancel context.CancelFunc) {
	f.queueMu.Lock()
	defer f.queueMu.Unlock()
	select {
	case <-f.done:
		cancel()
	default:
		f.cancelPacing = cancel
	}
}

func (f *udpFlow) Close() error {
	f.once.Do(func() {
		f.queueMu.Lock()
		f.lastSeen.Store(udpFlowClosing)
		close(f.done)
		cancelPacing := f.cancelPacing
		f.cancelPacing = nil
		queued := f.queue
		f.queue = udpFrameQueue{}
		f.queueMu.Unlock()
		if cancelPacing != nil {
			cancelPacing()
		}
		f.readMu.Lock()
		f.releaseFrame(f.pendingFrame)
		f.pendingFrame = nil
		f.pending = nil
		for queued.size > 0 {
			f.releaseFrame(queued.pop())
		}
		for {
			select {
			case frame := <-f.in:
				f.releaseFrame(frame)
			default:
				goto drained
			}
		}
	drained:
		f.readMu.Unlock()
		f.writeMu.Lock()
		f.releaseReplyBuffer()
		f.writeMu.Unlock()
		f.fwd.forget(f.key, f)
	})
	return nil
}

// LocalAddr is the forwarded port, which is what the metrics and the sniffer
// record a flow against.
func (f *udpFlow) LocalAddr() net.Addr  { return f.fwd.conn.LocalAddr() }
func (f *udpFlow) RemoteAddr() net.Addr { return f.peer }

// A datagram flow has no deadlines of its own: it is bounded by the idle reaper
// above, and the relay never sets one. Accepting them silently keeps it a
// net.Conn without pretending to honour something it does not implement.
func (f *udpFlow) SetDeadline(time.Time) error      { return nil }
func (f *udpFlow) SetReadDeadline(time.Time) error  { return nil }
func (f *udpFlow) SetWriteDeadline(time.Time) error { return nil }

// localForwardPort is the forwarded port a local connection arrived on.
//
// It used to be read with a bare type assertion to *net.TCPAddr, which was true
// of every local connection back when they were all TCP. A UDP flow is a
// net.Conn too, and that assertion would panic on the first datagram — so the
// port is asked for rather than assumed.
func localForwardPort(conn net.Conn) int {
	switch a := conn.LocalAddr().(type) {
	case *net.TCPAddr:
		return a.Port
	case *net.UDPAddr:
		return a.Port
	default:
		if _, port, err := net.SplitHostPort(conn.LocalAddr().String()); err == nil {
			if p, err := net.LookupPort("tcp", port); err == nil {
				return p
			}
		}
		return 0
	}
}

// isUDPFlow reports whether a local connection is a forwarded datagram flow.
//
// The PROXY protocol header is the reason this is needed: it is written into
// the tunnel ahead of the payload, and on a datagram flow those bytes would be
// read as the first frame's length and body. The real client address is already
// lost to a UDP backend anyway, so the header is skipped rather than corrupting
// the stream.
func isUDPFlow(conn net.Conn) bool {
	// A bandwidth cap wraps the flow; it is still a UDP flow underneath. Seen
	// only as a *limitedConn, it was given a PROXY header — which cannot
	// describe it, so the handler refused it and closed every UDP flow on a
	// capped tunnel with proxy_protocol on.
	if lc, wrapped := conn.(*limitedConn); wrapped {
		conn = lc.Conn
	}
	_, ok := conn.(*udpFlow)
	return ok
}
