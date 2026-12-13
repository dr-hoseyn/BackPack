#!/usr/bin/env bash
# Run only in a dedicated Linux test guest. Each case gets its own netns.
# Build and review the test binary as a regular user before invoking with sudo.
set -euo pipefail
bin=$(realpath "${1:?pass a compiled internal/e2e test binary}")
out=${2:?pass a new output directory}
mode=${3:-matrix}
[[ -x $bin ]]
mkdir "$out"
out=$(realpath "$out")
ulimit -n 262144
sha256sum "$bin" >"$out/binary.sha256"
uname -a >"$out/kernel"
status=0
run() {
    local users=$1 loss=$2 profile=$3 duration=$4 cuts=$5
    local name="$out/$users-$loss-${profile:-standard}-$duration-$cuts"
    local rc=0
    unshare -n sh -ec '
        ip link set lo up
        # The ephemeral port range is private to this namespace.
        echo "10240 65535" >/proc/sys/net/ipv4/ip_local_port_range
        exec "$@"
    ' sh env GOMAXPROCS="${GOMAXPROCS:-4}" BP_ASYMMETRIC_NETNS=1 \
        BP_WSSMUX_STRESS_COMPARE=1 BP_WSSMUX_STRESS=1 \
        BP_WSSMUX_STRESS_SOAK_USERS="$users" BP_WSSMUX_STRESS_DURATION="$duration" \
        BP_WSSMUX_STRESS_DIAL_RANGE="${DIAL_RANGE:-0}" \
        BP_WSSMUX_STRESS_DOUBLE_CUT="$cuts" BP_WSSMUX_STRESS_PROFILE="$profile" \
        BP_WSSMUX_STRESS_LOSS="$loss" BP_WSSMUX_STRESS_TRACE="$name.trace" \
        "$bin" -test.v -test.timeout="${TEST_TIMEOUT:-4h}" \
        -test.run='^TestWSSMuxBidirectionalStress$' >"$name.log" 2>&1 || rc=$?
    if ! grep -q '^--- PASS: TestWSSMuxBidirectionalStress ' "$name.log"; then rc=1; fi
    echo "$name $rc" | tee -a "$out/status"
    if (( rc != 0 )); then status=1; fi
}
case "$mode" in
    matrix)
        for users in 1000 10000 25000 50000; do
            for loss in 0% 0.01% 0.1% 1%; do
                run "$users" "$loss" "" "${DURATION:-185s}" 1
            done
        done
        for profile in jitter reorder burst; do
            run 10000 0.1% "$profile" "${DURATION:-185s}" 1
        done
        run 25000 0.1% "" "${SOAK_DURATION:-3h}" 1 ;;
    single) run "${USERS:-1000}" "${LOSS:-0.1%}" "${PROFILE:-}" "${DURATION:-185s}" "${DOUBLE_CUT:-0}" ;;
    # Negative control intentionally returns failure on verified timeouts.
    blackout) run 1000 0% blackout 24s 0 ;;
    *) echo "expected matrix, single or blackout" >&2; exit 2 ;;
esac
exit "$status"
