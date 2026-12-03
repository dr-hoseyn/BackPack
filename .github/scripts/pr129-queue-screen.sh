#!/usr/bin/env bash
set -euo pipefail

mode=$1
seed=$2
root=$RUNNER_TEMP
out="$root/results"
mkdir -p "$out"
order=(main current queue-floor fine-queue busy-ties fine-busy main-control)
if ((seed % 2)); then order=(main-control fine-busy busy-ties fine-queue queue-floor current main); fi
if [[ $mode == loss ]]; then
    for name in "${order[@]}"; do
        binary="$root/candidate.test"
        case $name in main|main-control) binary="$root/baseline.test";; esac
        queue=""; ties=""
        case $name in queue-floor) queue=floor;; fine-queue) queue=fine;; busy-ties) ties=1;; fine-busy) queue=fine; ties=1;; esac
        set +e
        env GOMAXPROCS=4 BP_RESOURCE_BENCHMARK=1 BP_RESOURCE_IDLE_CONNECTIONS=16 BP_RESOURCE_ROUNDS=8 \
            BP_RESOURCE_NETEM=1 BP_RESOURCE_NETEM_SEED="$seed" BP_RESOURCE_NETEM_LOSS_PERCENT=1 BP_RESOURCE_MUX_AUTO=1 \
            BP_WAN_QUEUE_EXPERIMENT="$queue" BP_WAN_BULK_TIES="$ties" BIN="$binary" \
            unshare --net -- bash -ec 'ip link set lo up; ulimit -n 16384; exec "$BIN" -test.run "^TestWSMuxResourceProfile$" -test.v -test.timeout 3m' \
            > "$out/$mode-$seed-$name.log" 2>&1
        status=$?
        set -e
        printf '%s\t%s\t%s\n' "$seed" "$name" "$status" >> "$out/$mode-$seed-status.tsv"
        tail -n 4 "$out/$mode-$seed-$name.log"
    done
    exit 0
fi

run_profile() (
    local name=$1
    ip netns add wssir
    ip netns add wsseu
    trap 'ip netns pids wssir | xargs -r kill; ip netns pids wsseu | xargs -r kill; ip netns del wssir; ip netns del wsseu' EXIT
    ip link add left type veth peer name right
    ip link set left netns wssir
    ip link set right netns wsseu
    ip -n wssir addr add 198.18.0.1/30 dev left
    ip -n wsseu addr add 198.18.0.2/30 dev right
    ip -n wssir link set lo up
    ip -n wsseu link set lo up
    ip -n wssir link set left up
    ip -n wsseu link set right up
    ip netns exec wssir tc qdisc add dev left root netem delay 43ms rate 750mbit limit 30000
    ip netns exec wsseu tc qdisc add dev right root netem delay 43ms rate 750mbit limit 30000
    ip netns exec wsseu ping -n -q -c 4 -i .2 -W 2 198.18.0.1
    local token binary queue ties backend
    token=$(openssl rand -hex 24)
    binary="$root/candidate.test"; queue=""; ties=""
    case $name in
      main|main-control) binary="$root/baseline.test";;
      queue-floor) queue=floor;;
      fine-queue) queue=fine;;
      busy-ties) ties=1;;
      fine-busy) queue=fine; ties=1;;
    esac
    local cli="$out/$mode-$seed-$name-client.log" srv="$out/$mode-$seed-$name-server.log"
    ip netns exec wsseu env GOMAXPROCS=3 BP_WAN_TOKEN="$token" BP_WAN_ROLE=client BP_WAN_REMOTE=198.18.0.1:20241 \
        "$root/candidate.test" -test.run '^TestWSMuxWANPeer$' -test.v -test.timeout 135s > "$cli" 2>&1 &
    local peer=$!
    for _ in {1..100}; do
        if grep -q '^WAN_BACKEND ' "$cli"; then break; fi
        sleep .1
    done
    backend=$(awk '$1 == "WAN_BACKEND" {print $2; exit}' "$cli")
    test -n "$backend"
    local status=0
    ip netns exec wssir env GOMAXPROCS=3 BP_WAN_TOKEN="$token" BP_WAN_ROLE=server BP_WAN_BACKEND="$backend" \
        BP_WAN_PORT=20241 BP_WAN_ENTRY=20242 BP_WAN_IDLE=1000 BP_WAN_SECONDS=18 BP_WAN_WORKERS=16 BP_WAN_MBPS=650 \
        BP_WAN_QUEUE_EXPERIMENT="$queue" BP_WAN_BULK_TIES="$ties" \
        "$binary" -test.run '^TestWSMuxWANPeer$' -test.v -test.timeout 135s > "$srv" 2>&1 || status=$?
    if ((status)); then kill "$peer" 2>/dev/null || true; fi
    wait "$peer" || status=1
    printf '%s\t%s\t%s\n' "$seed" "$name" "$status" >> "$out/$mode-$seed-status.tsv"
    tail -n 4 "$srv"
)
for name in "${order[@]}"; do
  run_profile "$name"
done

