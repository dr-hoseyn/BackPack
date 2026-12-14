#!/usr/bin/env bash
# One process per sample. This script never starts a soak by default.
set -euo pipefail
: "${TESTBIN:?path to the Linux network.test binary}"
profile=${1:-smoke}
run() {
  local mode=$1 n=$2 mbps=$3 kind=$4 duration=$5 timeout=$6
  BP_MATRIX=1 BP_MUX_STREAMS="$n" BP_MUX_DURATION="$duration" BP_MBPS="$mbps" BP_WORKLOAD="$kind" \
    "$TESTBIN" -test.run "^TestMPTCPTransportMatrix$/^$mode$" -test.v -test.timeout "$timeout" -test.count 1
}
for mode in wssmux tcp-tls mptcp-tls mptcpmux; do
  case "$profile" in
    smoke) run "$mode" 2 0 echo 250ms 12s ;;
    rates)
      for rate in 100 300 600; do run "$mode" 32 "$rate" bulk 60s 3m; done ;;
    scale)
      for n in 10000 25000 50000; do run "$mode" "$n" 0 echo 30s 30m; done ;;
    mixed) run "$mode" 128 300 mixed 60s 3m ;;
    silent) run "$mode" 10000 0 silent 30m 60m ;;
    soak) run "$mode" 128 100 mixed 24h 25h ;;
    *) echo 'profiles: smoke rates scale mixed silent soak' >&2; exit 2 ;;
  esac
done
