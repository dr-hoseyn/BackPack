package transport

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
)

// The trace is opt-in for one loopback forwarded port. It reports completed
// admissions, attempts and first responses without inspecting application bytes.
var muxTraceID atomic.Uint64

type muxTraceCounts struct {
	ready, busy, draining, closed int
}

type muxTraceSelection struct {
	at       time.Time
	rtt      time.Duration
	pressure int
	carriers muxTraceCounts
}
type muxAdmissionTrace struct {
	id          uint64
	accepted    time.Time
	sourcePort  int
	queueUS     int64
	selected    time.Time
	opened      time.Time
	carrierPort int
	initial     network.MuxTCPSnapshot
	selection   muxTraceSelection
}

func startMuxAdmissionTrace(local LocalTCPConn, port int, selected time.Time) *muxAdmissionTrace {
	if port == 0 || local.conn == nil {
		return nil
	}
	addr, ok := local.conn.LocalAddr().(*net.TCPAddr)
	if !ok || addr.Port != port || !addr.IP.IsLoopback() {
		return nil
	}
	source, ok := local.conn.RemoteAddr().(*net.TCPAddr)
	if !ok || !source.IP.IsLoopback() {
		return nil
	}
	return &muxAdmissionTrace{
		id: muxTraceID.Add(1), accepted: time.UnixMilli(local.timeCreated),
		sourcePort: source.Port,
		queueUS:    max(0, selected.UnixMilli()-local.timeCreated) * 1000,
		selected:   selected,
	}
}

func (t *muxAdmissionTrace) stage(stage string, at time.Time, counts muxTraceCounts) {
	fmt.Fprintf(os.Stderr, "WSSMUX_STAGE source_port=%d id=%d accepted_us=%d at_us=%d stage=%s carrier_port=%d rank_rtt_us=%d pressure=%d ready=%d busy=%d draining=%d closed=%d\n",
		t.sourcePort, t.id, t.accepted.UnixMicro(), at.UnixMicro(), stage, t.carrierPort,
		t.selection.rtt.Microseconds(), t.selection.pressure, counts.ready, counts.busy, counts.draining, counts.closed)
}

func muxTraceWriteFailure(err error) string {
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return "write_timeout"
	}
	return "carrier_unavailable"
}

func (q *muxLocalQueue) registerTraceCarrier(waiter *muxQueueWaiter, conn net.Conn) {
	q.mu.Lock()
	q.traceCarriers[waiter] = struct{}{}
	q.mu.Unlock()
	if conn != nil {
		fmt.Fprintf(os.Stderr, "WSSMUX_CARRIER peer=%s\n", conn.RemoteAddr())
	}
}

func (q *muxLocalQueue) traceCounts() muxTraceCounts {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.traceCarrierCounts(nil)
}

// Called under mu. A committed selection was eligible at the point of pop.
func (q *muxLocalQueue) traceCarrierCounts(selected *muxQueueWaiter) (counts muxTraceCounts) {
	for waiter := range q.traceCarriers {
		_, ready := q.waiters[waiter]
		switch {
		case waiter == selected:
			counts.ready++
		case waiter.isClosed():
			counts.closed++
		case waiter.draining != nil && waiter.draining():
			counts.draining++
		case ready:
			counts.ready++
		default:
			counts.busy++
		}
	}
	return
}

func (t *muxAdmissionTrace) sampleCarrier(conn net.Conn) {
	if conn == nil {
		return
	}
	if addr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		t.carrierPort = addr.Port
	}
	t.initial = network.SampleMuxTCP(conn)
}

type muxAdmissionReply struct {
	net.Conn
	trace     muxAdmissionTrace
	announced time.Time
	output    io.Writer
	carrier   net.Conn
	streamID  uint32
	reported  bool // only the relay's writer accesses this
}

func (c *muxAdmissionReply) UnderlyingConn() net.Conn { return c.Conn }

func (c *muxAdmissionReply) PreservesWriteBatching() {}

func (c *muxAdmissionReply) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 && !c.reported {
		first := time.Now()
		c.reported = true
		end := network.SampleMuxTCP(c.carrier)
		fmt.Fprintf(c.output, "WSSMUX_ADMISSION source_port=%d queue_us=%d open_us=%d announce_us=%d reply_us=%d carrier_port=%d stream_id=%d tcp_available=%t notsent_start=%d notsent_end=%d retrans_start=%d retrans_end=%d tcp_rtt_start_us=%d tcp_rtt_end_us=%d id=%d accepted_us=%d\n",
			c.trace.sourcePort, c.trace.queueUS, c.trace.opened.Sub(c.trace.selected).Microseconds(),
			c.announced.Sub(c.trace.opened).Microseconds(), first.Sub(c.announced).Microseconds(),
			c.trace.carrierPort, c.streamID, c.trace.initial.Available && end.Available,
			c.trace.initial.NotSentBytes, end.NotSentBytes, c.trace.initial.TotalRetrans, end.TotalRetrans,
			c.trace.initial.RTTUS, end.RTTUS, c.trace.id, c.trace.accepted.UnixMicro())
	}
	return n, err
}
