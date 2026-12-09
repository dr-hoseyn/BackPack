"""Instrument a disposable Linux checkout for the WSSMux benchmarks."""

import pathlib
import re
import sys


root = pathlib.Path(sys.argv[1])
if sys.argv[2:] == ["--buffers"]:
    smux = root / "third_party/smux"
    session = smux / "session.go"
    text = session.read_text()
    anchor = "case <-tickerPing.C:\n"
    if text.count(anchor) != 1:
        raise SystemExit("expected exactly one smux keepalive send case")
    text = text.replace(anchor, anchor + "\t\t\ts.traceReceiveAndWriteQueues()\n")
    anchor = "func (s *Session) waitReceiveCapacity(streamClosed, peerFinished <-chan struct{}) bool {\n"
    if text.count(anchor) != 1:
        raise SystemExit("expected exactly one smux receive-capacity wait")
    session.write_text(text.replace(anchor, anchor + "\tdefer s.traceReceivePressure(time.Now())\n"))
    stream = smux / "stream.go"
    text = stream.read_text()
    anchor = "func (s *stream) sendWindowUpdate(consumed uint32) error {\n"
    if text.count(anchor) != 1:
        raise SystemExit("expected exactly one smux window-update writer")
    stream.write_text(text.replace(anchor, anchor + "\tdefer s.traceSlowWindowUpdate(time.Now())\n"))
    (smux / "session_wssmux_instrumentation.go").write_text("""
package smux

import (
    "fmt"
    "os"
    "sync/atomic"
    "time"
)

func (s *Session) traceReceiveAndWriteQueues() {
    if !s.config.ReadControlWhenFull {
        return
    }
    receive := s.config.MaxReceiveBuffer - int(atomic.LoadInt32(&s.bucket))
    fmt.Fprintf(os.Stderr, "WSSMUX_BUFFER at_us=%d local=%s peer=%s version=%d streams=%d receive_bytes=%d shaper_input=%d shaper_ready=%d owned_payloads=%d\\n",
        time.Now().UnixMicro(), s.LocalAddr(), s.RemoteAddr(), s.config.Version, s.NumStreams(),
        receive, len(s.shaper), s.sq.Len(), s.writePayloads.Load())
}

func (s *Session) traceReceivePressure(start time.Time) {
    elapsed := time.Since(start)
    if s.config.ReadControlWhenFull && elapsed >= 10*time.Millisecond {
        fmt.Fprintf(os.Stderr, "WSSMUX_RECV_WAIT at_us=%d local=%s peer=%s version=%d wait_us=%d\\n",
            start.UnixMicro(), s.LocalAddr(), s.RemoteAddr(), s.config.Version, elapsed.Microseconds())
    }
}

func (s *stream) traceSlowWindowUpdate(start time.Time) {
    elapsed := time.Since(start)
    if s.sess.config.ReadControlWhenFull && elapsed >= 10*time.Millisecond {
        fmt.Fprintf(os.Stderr, "WSSMUX_UPD at_us=%d local=%s peer=%s stream=%d wait_us=%d\\n",
            start.UnixMicro(), s.sess.LocalAddr(), s.sess.RemoteAddr(), s.id, elapsed.Microseconds())
    }
}
""")
    sys.exit(0)

transport = root / "internal/server/transport"
queue = transport / "mux_local_queue.go"
fixture = transport / "wsmux_scheduler_benchmark_linux_test.go"
source = fixture.read_text()
start = source.index("const schedulerSampleCount")
end = source.index("var schedulerReportWork", start)
instrumentation = source[start:end].replace(
    "start      time.Time",
    """start time.Time
	work struct {
		notify, snapshots, copied, retries, versionRetries uint64
	}""",
)
(transport / "wsmux_scheduler_instrumentation_linux.go").write_text(
    'package transport\n\nimport ("slices"; "sync"; "sync/atomic"; "time")\n\n'
    + instrumentation
)
bench = source[:start] + source[end:]
bench = bench.replace(
    "var schedulerReportWork = func(*testing.B, *muxLocalQueue) {}",
    """func schedulerReportWork(b *testing.B, q *muxLocalQueue) {
	work := q.mu.work
	for name, count := range map[string]uint64{
		"notifyBalanced": work.notify,
		"snapshots": work.snapshots,
		"copied-candidates": work.copied,
		"ranking-retries": work.retries,
		"readyVersion-retries": work.versionRetries,
	} {
		b.ReportMetric(1000*float64(count)/float64(b.N), name+"/kop")
	}
}""",
)
source, changes = re.subn(r"\bmu\s+sync\.Mutex\b", "mu schedulerBenchMutex", queue.read_text())
if changes != 1:
    raise SystemExit("expected exactly one queue mutex")
source = source.replace('\t"sync"\n', "")
if "func (q *muxLocalQueue) notifyBalanced() {" in source:
    source = source.replace(
        "func (q *muxLocalQueue) notifyBalanced() {",
        "func (q *muxLocalQueue) notifyBalanced() {\n" +
        "if schedulerBenchTiming.Load() { q.mu.work.notify++ }",
    ).replace(
        "candidates := q.candidates",
        "candidates := q.candidates\n" +
        "if schedulerBenchTiming.Load() { q.mu.work.snapshots++; q.mu.work.copied += uint64(len(candidates)) }",
    )
    anchor = "next != nil && next.unavailable()) {"
    if source.count(anchor) != 1:
        raise SystemExit("expected a single ranking retry guard")
    source = source.replace(
        anchor,
        anchor + "\nif schedulerBenchTiming.Load() { q.mu.work.retries++; if version != q.readyVersion { q.mu.work.versionRetries++ } }",
    )
queue.write_text(source)
fixture.write_text(bench)
if len(sys.argv) > 2 and sys.argv[2] == "--stress":
    (root / "internal/e2e/wssmux_stress_lock_linux_test.go").write_text("""
package e2e

import "github.com/backpack/backpack/internal/server/transport"

func init() {
	wssMuxStressLockTiming = func() func() int64 {
		transport.WSMuxBenchStartLockTiming()
		return transport.WSMuxBenchLockP99
	}
}
""")
