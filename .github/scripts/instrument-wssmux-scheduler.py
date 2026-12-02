"""Instrument a disposable Linux checkout for the WSSMux benchmarks."""

import pathlib
import re
import sys


root = pathlib.Path(sys.argv[1])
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
    )
    if "candidates := q.readyWaiters" in source:
        source = source.replace(
            "candidates := q.readyWaiters",
            "candidates := q.readyWaiters\nif schedulerBenchTiming.Load() { q.mu.work.snapshots++ }",
        ).replace(
            "q.readyWaiters = slices.Clone(q.readyWaiters)",
            "if schedulerBenchTiming.Load() { q.mu.work.copied += uint64(len(q.readyWaiters)) }\n"
            "q.readyWaiters = slices.Clone(q.readyWaiters)",
        )
    else:
        source = source.replace(
            "candidates := q.candidates",
            "candidates := q.candidates\n"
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
