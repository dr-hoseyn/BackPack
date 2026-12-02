"""Instrument temporary benchmark checkouts without changing production code."""

import pathlib
import re
import sys


transport = pathlib.Path(sys.argv[1]) / "internal/server/transport"
queue = transport / "mux_local_queue.go"
fixture = transport / "wsmux_rtt_benchmark_linux_test.go"
source = fixture.read_text()
start = source.index("const schedulerSampleCount")
end = source.index("func reportSchedulerP99", start)
(transport / "wsmux_scheduler_instrumentation_linux.go").write_text(
    'package transport\n\nimport ("sync"; "sync/atomic"; "time")\n\n'
    + source[start:end]
)
fixture.write_text(source[:start] + source[end:])
source, changes = re.subn(r"\bmu\s+sync\.Mutex\b", "mu schedulerBenchMutex", queue.read_text())
if changes != 1:
    raise SystemExit("expected exactly one queue mutex")
queue.write_text(source.replace('\t"sync"\n', ""))
