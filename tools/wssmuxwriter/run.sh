#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${1:?usage: run.sh RESULTS_DIRECTORY [BASELINE_SHA] [CANDIDATE_SHA]}"
baseline="${2:-a759598d0153d8537786ed7e07c806b60b5f38c3}"
candidate="${3:-$(git -C "$here" rev-parse HEAD)}"
fixture=4c395fa060a82c196e5fbbb6312d2c117ad5dc15
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

git -C "$work" init -q
git -C "$work" fetch -q --depth=1 https://github.com/dr-hoseyn/BackPack.git "$fixture"
git -C "$work" checkout -q FETCH_HEAD -- tools/wssmuxprofile
profile="$work/tools/wssmuxprofile"

# Reuse the published workload. The extension adds repetitions and collects
# post-GC live heap after both process measurement windows have ended.
python3 - "$profile" <<'PY'
import sys
from pathlib import Path

root = Path(sys.argv[1])

def update(name, changes):
    path = root / name
    content = path.read_text()
    for before, after in changes:
        if content.count(before) != 1:
            raise RuntimeError(f"fixture anchor changed in {path.name}: {before!r}")
        content = content.replace(before, after)
    path.write_text(content)

update("run.sh", [('samples="1 2 3 4 5"', 'samples="1 2 3 4 5 6 7 8 9 10"')])
update("workload.go.txt", [
    ('HeapInuse  uint64  `json:"heap_inuse_bytes"`',
     'HeapInuse  uint64  `json:"heap_inuse_bytes"`\n\tLiveHeap uint64 `json:"live_heap_bytes"`'),
    ('cpu := func(a, b unix.Timeval)',
     '''var liveHeap uint64
	if mode == "clean" {
		fmt.Println("IO_MEASURED")
		next(in, "collect")
		runtime.GC()
		var live runtime.MemStats
		runtime.ReadMemStats(&live)
		liveHeap = live.HeapAlloc
	}
	cpu := func(a, b unix.Timeval)'''),
    ('HeapInuse: after.HeapInuse,', 'HeapInuse: after.HeapInuse, LiveHeap: liveHeap,'),
    ('clientPeer.send(t, "end")\n\tpeerData',
     '''clientPeer.send(t, "end")
	if mode == "clean" {
		serverPeer.next(t, "IO_MEASURED")
		clientPeer.next(t, "IO_MEASURED")
		serverPeer.send(t, "collect")
		clientPeer.send(t, "collect")
	}
	peerData'''),
])
PY

bash "$profile/run.sh" "$out" "$baseline" "$candidate"
printf '%s\n' "$fixture" > "$out/fixture-revision.txt"
python3 "$here/compare.py" "$out" | tee "$out/comparison.md"
