#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${1:?usage: run.sh RESULTS_DIRECTORY}"
out="$(mkdir -p "$out" && cd "$out" && pwd)"
baseline=a759598d0153d8537786ed7e07c806b60b5f38c3
candidate=b5e9ff56ef2fbaca67de051ac5a1e5b079894fb2
fixture=4c395fa060a82c196e5fbbb6312d2c117ad5dc15
repo=https://github.com/dr-hoseyn/BackPack.git
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

export GOMAXPROCS=4
export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.26.11}"
{
  uname -a
  lscpu
  go version
  printf 'GOMAXPROCS=%s\nGODEBUG=%s\nGOGC=%s\nGOMEMLIMIT=%s\n' "$GOMAXPROCS" "${GODEBUG:-}" "${GOGC:-}" "${GOMEMLIMIT:-}"
} > "$out/environment.txt"
printf 'base\t%s\nhead\t%s\nfixture\t%s\n' "$baseline" "$candidate" "$fixture" > "$out/revisions.tsv"

git -C "$work" init -q
git -C "$work" fetch -q --depth=1 "$repo" "$fixture"
git -C "$work" show FETCH_HEAD:tools/wssmuxprofile/workload.go.txt > "$work/fixture.go"
python3 "$here/prepare.py" "$work/fixture.go" "$out/instrumented-fixture.go"

for rev in base head; do
  sha="$baseline"
  if [[ "$rev" == head ]]; then sha="$candidate"; fi
  tree="$work/$rev"
  git init -q "$tree"
  git -C "$tree" fetch -q --depth=1 "$repo" "$sha"
  git -C "$tree" checkout -q --detach FETCH_HEAD
  cp "$out/instrumented-fixture.go" "$tree/internal/e2e/local_wssmux_heap_test.go"
  (
    cd "$tree"
    git diff --exit-code HEAD
    go test -c -o "$work/$rev.test" ./internal/e2e
    git diff --exit-code HEAD
    go list -m -json github.com/gorilla/websocket github.com/xtaci/smux github.com/refraction-networking/utls
  ) > "$out/$rev-modules.log"
done

run_one() {
  local cohort="$1" rev="$2" sample="$3" rate="$4"
  local run_dir="$out/$cohort-$rev-$sample"
  mkdir "$run_dir"
  printf '%s\t%s\t%s\n' "$cohort" "$rev" "$sample" >> "$out/order.tsv"
  BP_IO_MODE=clean BP_IO_TRAFFIC=mixed BP_IO_FRAME=32768 BP_IO_REV="$rev" BP_IO_SAMPLE="$sample" \
    BP_IO_DIR="$run_dir" BP_HEAP_COHORT="$cohort" BP_HEAP_PROFILE_RATE="$rate" \
    "$work/$rev.test" -test.run='^TestWSSMuxIOBenchmark$' -test.v -test.timeout=35s | tee "$run_dir/test.log"
}

# Separate controls retain the standard profiler rate. The aged cohort has the
# same timed workload and one extra GC after the first snapshot. No profile is
# serialized before the last snapshot in any cohort.
for sample in 1 2 3 4 5 6 7 8; do
  revisions=(base head)
  if (( sample % 2 == 0 )); then revisions=(head base); fi
  cohorts=(control sampled)
  if (( sample % 4 >= 2 )); then cohorts=(sampled control); fi
  if (( sample <= 6 )); then cohorts+=(aged); fi
  for cohort in "${cohorts[@]}"; do
    rate=8192
    if [[ "$cohort" == control ]]; then rate=""; fi
    for rev in "${revisions[@]}"; do
      run_one "$cohort" "$rev" "$sample" "$rate"
    done
  done
done
