package network

import (
	"encoding/binary"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/xtaci/smux"
)

// NewWatchedMuxSession ties smux's lifetime to terminal socket errors. smux
// reports those errors to stream operations but leaves CloseChan open until
// its keepalive closes the session. An idle pool worker waits on CloseChan.
func NewWatchedMuxSession(conn net.Conn, cfg *smux.Config, start func(io.ReadWriteCloser, *smux.Config) (*smux.Session, error)) (*smux.Session, error) {
	return newWatchedMuxSession(conn, cfg, start, nil, nil, nil)
}

// NewWatchedStreamSession tracks stream progress and releases admission after wire close.
func NewWatchedStreamSession(conn net.Conn, cfg *smux.Config, start func(io.ReadWriteCloser, *smux.Config) (*smux.Session, error), onClose func(), progress *MuxWriteProgress) (*smux.Session, error) {
	return newWatchedMuxSession(conn, cfg, start, nil, onClose, progress)
}

// NewWatchedWSMuxSession optionally tunes the TCP queue of the WSSMux data
// carrier underneath the wire connection's TLS and WebSocket framing.
// Once the session starts, onClose runs after smux closes the wire.
func NewWatchedWSMuxSession(conn, carrier net.Conn, cfg *smux.Config, start func(io.ReadWriteCloser, *smux.Config) (*smux.Session, error), onClose func(), writes ...*MuxWriteProgress) (*smux.Session, error) {
	var progress *MuxWriteProgress
	if len(writes) != 0 {
		progress = writes[0]
	}
	// Only the secure data path supplies a carrier. Legacy raw peers
	// and plain WebSockets keep their original sender. The base config
	// may be shared by sessions negotiating different versions.
	if ws, ok := conn.(*webSocketStream); ok && ws != nil && carrier != nil && cfg != nil {
		if cfg.Version == 2 && os.Getenv("BP_WSSMUX_BATCH") == "1" {
			local := *cfg
			local.BatchWrites = true
			cfg = &local
		}
		// Only the reverse single-frame sender serializes an open with
		// its target or cancellation. Batch vectors may mix streams.
		ws.pairTarget = ws.announceOpen && !cfg.BatchWrites
		if cfg.Version == 2 && !cfg.BatchWrites {
			// A default 32752-byte PSH spans two TLS records. Send the
			// ciphertext together without changing credit or scheduling.
			ws.queueFrames = true
			layer := recordLayer(carrier)
			if layer != nil && (layer.lan || layer.ordinary) {
				ws.recordWriter = layer
				if layer.ordinary {
					// Allow one small data frame ahead of a bulk turn.
					// Keep the shared session config unchanged.
					local := *cfg
					local.PreferShortWrites = true
					cfg = &local
				}
			}
			if layer != nil && layer.lan {
				// Preserve smaller limits and the shared peer config.
				local := *cfg
				local.MaxStreamBuffer = min(local.MaxStreamBuffer, 512<<10)
				local.GrowReceiveWindow = true
				// Only the opt-in Windows LAN path requests a send buffer
				// matching the profile ceiling. Keep explicit socket tuning.
				if runtime.GOOS == "windows" && !layer.manualSendBuffer {
					if tcp, ok := layer.Conn.(*net.TCPConn); ok {
						_ = tcp.SetWriteBuffer(512 << 10)
					}
				}
				cfg = &local
				ws.queueFrames = false
			}
		}
	}
	tune := newWSMuxBacklogTuner(carrier)
	if cfg != nil && cfg.BatchWrites && cfg.Version == 2 && cfg.DelayedWrites != nil {
		tune = tuneHybridSender(carrier, cfg.DelayedWrites, tune)
	}
	return newWatchedMuxSession(conn, cfg, start, tune, onClose, progress)
}

func newWatchedMuxSession(conn net.Conn, cfg *smux.Config, start func(io.ReadWriteCloser, *smux.Config) (*smux.Session, error), tune func(time.Time), onClose func(), progress *MuxWriteProgress) (*smux.Session, error) {
	if cfg == nil {
		cfg = smux.DefaultConfig()
	}
	framed, _ := conn.(*webSocketStream)
	if framed != nil {
		framed.muxOwned.Store(true)
	}
	socket := &muxSocket{Conn: conn, timeout: cfg.KeepAliveTimeout, tuneBacklog: tune, onClose: onClose, progress: progress}
	var wire net.Conn = socket
	if writer, ok := conn.(muxVectorWriter); ok {
		wire = &muxVectorSocket{muxSocket: socket, writer: writer}
	} else if tcp, ok := conn.(*net.TCPConn); ok {
		wire = &muxTCPSocket{muxSocket: socket, tcp: tcp, buffers: make(net.Buffers, 0, 2)}
	}
	session, err := start(wire, cfg)
	if err != nil {
		if framed != nil {
			framed.muxOwned.Store(false)
		}
		return nil, err
	}
	socket.mu.Lock()
	socket.session = session
	failed := socket.failed
	socket.mu.Unlock()
	if failed {
		session.CloseAsync()
	}
	return session, nil
}

type muxSocket struct {
	net.Conn
	timeout     time.Duration
	tuneBacklog func(time.Time) // accessed only by the smux sender
	progress    *MuxWriteProgress
	deadline    time.Time  // only smux's sender accesses this
	mu          sync.Mutex // used only during registration or after an I/O failure
	session     *smux.Session
	failed      bool
	onClose     func()
}

func (c *muxSocket) result(n int, err error) (int, error) {
	if err != nil {
		c.mu.Lock()
		first := !c.failed
		c.failed = true
		session := c.session
		c.mu.Unlock()
		if first && session != nil {
			// Mark the mux closed now and shut down the wire off its I/O loop.
			session.CloseAsync()
		}
	}
	return n, err
}

func (c *muxSocket) Close() error {
	err := c.Conn.Close()
	if c.onClose != nil {
		c.onClose()
	}
	return err
}

func (c *muxSocket) Read(p []byte) (int, error) {
	return c.result(c.Conn.Read(p))
}

func (c *muxSocket) prepareWrite() error {
	if c.timeout <= 0 && c.tuneBacklog == nil {
		return nil
	}
	now := time.Now()
	if c.tuneBacklog != nil {
		c.tuneBacklog(now)
	}
	// A stream deadline only bounds its wait for smux's sender. Bound the
	// physical write too, without resetting its timer for every mux frame.
	if c.timeout > 0 && c.deadline.Sub(now) <= c.timeout/2 {
		c.deadline = now.Add(c.timeout)
		return c.Conn.SetWriteDeadline(c.deadline)
	}
	return nil
}

func (c *muxSocket) Write(p []byte) (int, error) {
	if err := c.prepareWrite(); err != nil {
		return c.result(0, err)
	}
	n, err := c.Conn.Write(p)
	return c.writeResult(n, len(p), err, p)
}

func (c *muxSocket) writeResult(n, want int, err error, header []byte) (int, error) {
	if err == nil && n != want {
		err = io.ErrShortWrite
	}
	if err == nil {
		c.progress.wrote(header, n)
	}
	return c.result(n, err)
}

type muxVectorWriter interface {
	WriteBuffers([][]byte) (int, error)
}

func muxVectorBytes(parts [][]byte) int {
	n := 0
	for _, part := range parts {
		n += len(part)
	}
	return n
}

type muxVectorSocket struct {
	*muxSocket
	writer muxVectorWriter
}

// OrdinaryWSSMux identifies negotiated, non-LAN v2 sessions at smux
// construction. Raw, plain and batch carriers retain their own policies.
func (c *muxVectorSocket) OrdinaryWSSMux() bool {
	ws, ok := c.writer.(*webSocketStream)
	return ok && ws.queueFrames
}

func (c *muxVectorSocket) WriteBuffers(p [][]byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := c.prepareWrite(); err != nil {
		return c.result(0, err)
	}
	want := muxVectorBytes(p)
	n, err := c.writer.WriteBuffers(p)
	return c.writeResult(n, want, err, p[0])
}

// QueuedFrameLimit is called by the sole smux sender between writes.
// A withheld SYN must still see its target or cancellation individually.
// Keep the LAN sender's dedicated two-frame turns unchanged.
func (c *muxVectorSocket) QueuedFrameLimit() int {
	ws, ok := c.writer.(*webSocketStream)
	if !ok || !ws.queueFrames {
		return 0
	}
	ws.writeMu.Lock()
	defer ws.writeMu.Unlock()
	if ws.openPending {
		return 0
	}
	return WebSocketTLSReadSize(tlsRecordPlaintextSize)
}

// WriteFrameBatch receives complete header/body pairs from the sole smux
// sender. Report progress for each successful data frame, never for a
// different stream, an update, or a partially failed WebSocket message.
func (c *muxVectorSocket) WriteFrameBatch(parts [][]byte) (int, error) {
	if len(parts) == 2 {
		return c.WriteBuffers(parts)
	}
	if err := c.prepareWrite(); err != nil {
		return c.result(0, err)
	}
	n, err := c.writer.WriteBuffers(parts)
	if err == nil && n != muxVectorBytes(parts) {
		err = io.ErrShortWrite
	}
	if err == nil && c.progress != nil {
		for i := 0; i < len(parts); i += 2 {
			c.progress.wrote(parts[i], len(parts[i])+len(parts[i+1]))
		}
	}
	return c.result(n, err)
}

// Only a concrete TCP socket takes this path. Passing TLS or WebSocket
// wrappers to net.Buffers would turn one frame into separate writes instead
// of a single vectored socket write. smux has exactly one sender.
type muxTCPSocket struct {
	*muxSocket
	tcp     *net.TCPConn
	buffers net.Buffers
}

func (c *muxTCPSocket) WriteBuffers(p [][]byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := c.prepareWrite(); err != nil {
		return c.result(0, err)
	}
	// WriteTo consumes its descriptors. Copy those, never the payload or the
	// caller's descriptors, and reuse their storage across frames.
	c.buffers = append(c.buffers[:0], p...)
	saved := c.buffers
	want := muxVectorBytes(p)
	n, err := c.buffers.WriteTo(c.tcp)
	clear(saved)
	c.buffers = saved[:0]
	return c.writeResult(int(n), want, err, p[0])
}

// WriteOwnedFrame consumes one private smux buffer synchronously.
func (c *muxVectorSocket) WriteOwnedFrame(header, storage []byte) (int, error) {
	if len(header) != smuxHeaderSize || len(storage) < smux.FrameHeadroom {
		return 0, io.ErrShortBuffer
	}
	ws, ok := c.writer.(*webSocketStream)
	if !ok {
		return c.WriteBuffers([][]byte{header, storage[smux.FrameHeadroom:]})
	}
	if err := c.prepareWrite(); err != nil {
		return c.result(0, err)
	}
	n, err := ws.writeOwned(header, storage)
	return c.writeResult(n, len(storage)-smux.FrameHeadroom+len(header), err, header)
}

// WriteOwnedPair writes two consecutive PSH frames in the same binary
// message. smux has already inserted a copy of tail into the body. Client
// masking may modify that copy, so progress uses the immutable headers.
func (c *muxVectorSocket) WriteOwnedPair(first, tail, storage []byte) (int, error) {
	if len(first) != smuxHeaderSize || len(tail) != smuxHeaderSize {
		return 0, io.ErrShortBuffer
	}
	n1 := int(binary.LittleEndian.Uint16(first[2:]))
	n2 := int(binary.LittleEndian.Uint16(tail[2:]))
	if len(storage) != smux.FrameHeadroom+n1+smuxHeaderSize+n2 {
		return 0, io.ErrShortBuffer
	}
	n, err := c.WriteOwnedFrame(first, storage)
	if err == nil {
		c.progress.wrote(tail, n2+smuxHeaderSize)
	}
	return n, err
}
