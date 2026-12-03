#!/usr/bin/env bash
set -euo pipefail

mode=$1
seed=$2
root=$RUNNER_TEMP
out="$root/results"
mkdir -p "$out"
order=(main candidate candidate-control main-control)
if ((seed % 2)); then order=(main-control candidate-control candidate main); fi
if [[ $mode == loss ]]; then
    for name in "${order[@]}"; do
        binary="$root/candidate.test"
        case $name in main|main-control) binary="$root/baseline.test";; esac
        set +e
        env GOMAXPROCS=4 BP_RESOURCE_BENCHMARK=1 BP_RESOURCE_IDLE_CONNECTIONS=16 BP_RESOURCE_ROUNDS=8 \
            BP_RESOURCE_NETEM=1 BP_RESOURCE_NETEM_SEED="$seed" BP_RESOURCE_NETEM_LOSS_PERCENT=1 BP_RESOURCE_MUX_AUTO=1 \
            BIN="$binary" \
            unshare --net -- bash -ec 'ip link set lo up; ulimit -n 16384; exec "$BIN" -test.run "^TestWSMuxResourceProfile$" -test.v -test.timeout 3m' \
            > "$out/$mode-$seed-$name.log" 2>&1
        status=$?
        set -e
        printf '%s\t%s\t%s\n' "$seed" "$name" "$status" >> "$out/$mode-$seed-status.tsv"
        tail -n 4 "$out/$mode-$seed-$name.log"
    done
    exit 0
fi
