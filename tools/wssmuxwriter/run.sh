#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${1:?usage: run.sh RESULTS_DIRECTORY [BASELINE_SHA] [CANDIDATE_SHA]}"
baseline="${2:-da2fbb6b21e49909e4ba20425eb9399e2efdc96c}"
candidate="${3:-$(git -C "$here" rev-parse HEAD)}"

export BP_IO_CLEAN_PAIRS="${BP_IO_CLEAN_PAIRS:-10}"
export BP_IO_SUSTAINED_PAIRS="${BP_IO_SUSTAINED_PAIRS:-5}"
export BP_IO_MEASURE_HEAP=1

bash "$here/../wssmuxprofile/run.sh" "$out" "$baseline" "$candidate"
printf '%s\n' "$(git -C "$here" rev-parse HEAD)" > "$out/fixture-revision.txt"
python3 "$here/compare.py" "$out" | tee "$out/comparison.md"
