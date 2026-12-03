"""Measure short-connection latency from eight concurrent probe workers."""
from pathlib import Path
import sys

file = Path(sys.argv[1]) / "internal/e2e/wssmux_resources_test.go"
source = file.read_text(encoding="utf-8")
source = source.replace(
    "\tvar probeErr error\n",
    """	const probeWorkers = 8
	var probeSamples [probeWorkers][]time.Duration
	var probeErrors [probeWorkers]error
""",
)
start = source.index("\tprobes.Go(func()")
end = source.index("\n\tfor range workers", start)
source = source[:start] + """	for worker := range probeWorkers {
		probes.Go(func() {
			for {
				select {
				case <-bulkDone:
					return
				default:
				}
				start := time.Now()
				if err := tun.roundTrip(payload[:128]); err != nil {
					probeErrors[worker] = err
					return
				}
				probeSamples[worker] = append(probeSamples[worker], time.Since(start))
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
""" + source[end:]
source = source.replace(
    """	if probeErr != nil {
		t.Fatal(probeErr)
	}""",
    """	for worker, err := range probeErrors {
		if err != nil {
			t.Fatalf("probe worker %d: %v", worker, err)
		}
		latencies = append(latencies, probeSamples[worker]...)
	}
	if len(latencies) < 100 {
		t.Fatalf("insufficient probes: %d", len(latencies))
	}""",
)
file.write_text(source, encoding="utf-8")
