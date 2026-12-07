#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${1:?usage: run.sh <new-results-directory> [baseline] [candidate]}"
out="$(mkdir -p "$out" && cd "$out" && pwd)"
baseline="${2:-2e22b041c895f1663eaf1e758871699190654051}"
candidate="${3:-4c3cf4e3a242d8a5a7f58b6610608c66b38e6e36}"
repo=https://github.com/dr-hoseyn/BackPack.git
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
export GOMAXPROCS=4
export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.26.11}"
privileged=()
if [[ $(id -u) != 0 ]]; then privileged=(sudo -n); fi

uname -a
go version
strace -V
tcpdump --version
printf '%s\t%s\n' "$baseline" "$candidate" > "$out/revisions.tsv"
{
  uname -a
  go version
  lscpu
  strace -V
  tcpdump --version
  printf 'Trace UID: %s\n' "$(id -u)"
  if [[ -r /proc/sys/kernel/yama/ptrace_scope ]]; then
    printf 'Yama ptrace_scope: %s\n' "$(cat /proc/sys/kernel/yama/ptrace_scope)"
  fi
} > "$out/environment.txt" 2>&1

for role in base head; do
  sha="$baseline"
  if [[ "$role" == head ]]; then sha="$candidate"; fi
  tree="$work/$role"
  git init -q "$tree"
  git -C "$tree" fetch -q --depth=1 "$repo" "$sha"
  git -C "$tree" checkout -q --detach FETCH_HEAD
  cp "$here/workload.go.txt" "$tree/internal/e2e/local_wssmux_io_bench_test.go"
  (cd "$tree" && go test -c -o "$work/io-$role.test" ./internal/e2e)
done
(cd "$here/split" && go build -o "$work/split" .)

for mode in clean trace profile alloc; do
  for traffic in bulk mixed; do
    samples="1 2 3 4 5"
    if [[ "$mode" != clean ]]; then samples=1; fi
    for sample in $samples; do
      order="base head"
      if (( sample % 2 == 0 )); then order="head base"; fi
      for role in $order; do
        dir="$out/$mode-$traffic-$role-$sample"
        mkdir "$dir"
        if [[ "$mode" == trace ]]; then
          # Capture only IPv4 loopback packets whose payload starts with a
          # TLS handshake record. Measure latency on a separate clean pass.
          "${privileged[@]}" timeout -s INT 8s tcpdump -Z root -i lo -U -s4096 \
            -w "$dir/handshake.pcap" \
            'ip and tcp and tcp[((tcp[12] & 0xf0) >> 2)] = 0x16' > "$dir/capture.log" 2>&1 &
          capture=$!
          sleep .3
        fi
        env GOMAXPROCS=4 BP_IO_MODE="$mode" BP_IO_TRAFFIC="$traffic" BP_IO_REV="$role" \
          BP_IO_SAMPLE="$sample" BP_IO_DIR="$dir" BP_IO_FRAME=32768 \
          "$work/io-$role.test" -test.run='^TestWSSMuxIOBenchmark$' -test.v -test.timeout=3m 2>&1 | tee "$dir/test.log"
        if [[ "$mode" == trace ]]; then
          rc=0
          wait "$capture" || rc=$?
          if [[ "$rc" != 0 && "$rc" != 124 ]]; then exit "$rc"; fi
          if [[ $(id -u) != 0 ]]; then sudo -n chown "$(id -u):$(id -g)" "$dir/handshake.pcap"; fi
        fi
        if [[ "$mode" == profile || "$mode" == alloc ]]; then
          kind=cpu
          if [[ "$mode" == alloc ]]; then kind=alloc; fi
          for peer in server client; do "$work/split" "$kind" "$dir" "$peer"; done
        fi
      done
    done
  done
done
python3 "$here/trace.py" "$out" > "$out/summary.json"
python3 "$here/report.py" "$out" > "$out/study.json"
