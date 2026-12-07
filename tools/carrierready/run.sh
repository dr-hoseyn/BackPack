#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${1:?usage: run.sh RESULTS_DIRECTORY [baseline|paired]}"
mode="${2:-baseline}"
out="$(mkdir -p "$out" && cd "$out" && pwd)"
revision=a759598d0153d8537786ed7e07c806b60b5f38c3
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
  strace -V
} > "$out/environment.txt"
printf 'main\t%s\nfixture\t%s\n' "$revision" "$fixture" > "$out/revisions.tsv"
git -C "$work" init -q
git -C "$work" fetch -q --depth=1 "$repo" "$fixture"
git -C "$work" fetch -q --depth=1 "$repo" "$revision"
git -C "$work" checkout -q --detach FETCH_HEAD
profile="$out/fixture"
mkdir "$profile"
git -C "$work" archive "$fixture" tools/wssmuxprofile | tar -xf - -C "$profile" --strip-components=2
python3 "$here/fixture.py" "$profile/workload.go.txt"
cp "$profile/workload.go.txt" "$work/internal/e2e/local_carrier_ready_test.go"
(cd "$work" && go test -c -o "$work/base.test" ./internal/e2e)
(cd "$profile/split" && go build -o "$work/split" .)

variants=(base)
if [[ "$mode" == paired ]]; then
  variants+=(contiguous vector)
  bash "$here/prototype.sh" "$work" "$out"
fi

run_one() {
  local pass="$1" workload="$2" rev="$3" sample="$4"
  local bin="$work/base.test" dir="$out/$pass-$workload-$rev-$sample"
  if [[ "$rev" != base ]]; then bin="$work/candidate.test"; fi
  mkdir "$dir"
  env BP_READY_WRITE="$rev" BP_IO_MODE="$pass" BP_IO_TRAFFIC="$workload" BP_IO_REV="$rev" \
    BP_IO_SAMPLE="$sample" BP_IO_DIR="$dir" BP_IO_FRAME=32768 \
    "$bin" -test.run='^TestWSSMuxIOBenchmark$' -test.v -test.timeout=90s 2>&1 | tee "$dir/test.log"
  if [[ "$pass" == profile ]]; then
    for role in server client; do "$work/split" cpu "$dir" "$role"; done
  fi
}

for workload in bulk mixed; do
  for sample in {1..10}; do
    if [[ "$mode" == paired && $((sample % 2)) == 0 ]]; then
      order=(vector contiguous base)
    else
      order=("${variants[@]}")
    fi
    for rev in "${order[@]}"; do run_one clean "$workload" "$rev" "$sample"; done
  done
  for rev in "${variants[@]}"; do
    for pass in trace profile; do run_one "$pass" "$workload" "$rev" 1; done
  done
done
python3 "$profile/trace.py" "$out" > "$out/summary.json"
