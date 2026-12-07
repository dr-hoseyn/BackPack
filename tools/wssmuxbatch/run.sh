#!/usr/bin/env bash
set -euo pipefail

repo=$(git rev-parse --show-toplevel)
output=$(realpath -m "${1:?pass an output directory}")
mkdir -p "$output"
scratch=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/backpack-batch.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
git -C "$repo" -c core.autocrlf=false archive HEAD | tar -xf - -C "$scratch"

cd "$scratch"
module=github.com/xtaci/smux
version=$(go list -m -f '{{.Version}}' "$module")
if [[ "$version" != v1.5.60 ]]; then
    printf 'The experiment patch targets smux v1.5.60, found %s\n' "$version" >&2
    exit 1
fi
source_dir=$(go list -m -f '{{.Dir}}' "$module")
if [[ -z "$source_dir" ]]; then
    go mod download "$module"
    source_dir=$(go list -m -f '{{.Dir}}' "$module")
fi
cp -R "$source_dir" smux-prototype
chmod -R u+w smux-prototype
git apply tools/wssmuxbatch/experiment.patch
go mod edit -replace="$module@$version=./smux-prototype"

export GOMAXPROCS=4 BP_WSSMUX_BOUNDED=1 BP_WSSMUX_CHURN=1
export BP_LOCAL_BATCH_TIMING=0
go test -race github.com/xtaci/smux -run '^TestPrototype' -count=1 -v | tee "$output/smux-tests.log"
go test -c -o "$scratch/wssmux-batch" ./internal/e2e
BP_LOCAL_BATCH_PROTOTYPE=1 "$scratch/wssmux-batch" -test.v -test.timeout=90s \
    -test.run '^(TestWSMuxCarriesTrafficThroughAFramingProxy|TestWSMuxNegotiatedVersionsCarryRealTraffic|TestWSMuxHalfCloseTimeoutClosesIdleForward|TestWSSMuxReplacesOneFailedDataCarrierDuringTraffic|TestWSMuxPrototypeHalfClose|TestWSMuxPrototypeCarrierCut)$' \
    | tee "$output/compatibility.log"

run_case() {
    local mode=$1 file=$2 test=$3
    shift 3
    BP_LOCAL_BATCH_PROTOTYPE="$mode" "$scratch/wssmux-batch" -test.v -test.timeout=60s -test.run "^$test$" "$@" > "$file" 2>&1 || {
        cat "$file"
        return 1
    }
    grep -E '\b(SMALL|CHURN|MIXED|PROTOTYPE|STAGE|SCALE) ' "$file"
}

for workload in small churn mixed; do
    case "$workload" in
        small) test=TestWSMuxPrototypeSmallFrames ;;
        churn) test=TestWSMuxConnectionChurnProfile ;;
        mixed) test=TestWSMuxPrototypeMixed ;;
    esac
    for pair in 0 1 2 3 4 5; do
        modes=(0 1)
        if (( pair % 2 == 1 )); then modes=(1 0); fi
        for mode in "${modes[@]}"; do
            run_case "$mode" "$output/$workload-$pair-$mode.log" "$test"
        done
    done

    # Collect queue/write/response p99 and staging copies separately.
    for mode in 0 1; do
        BP_LOCAL_BATCH_TIMING=1 run_case "$mode" "$output/diagnostic-$workload-$mode.log" "$test"
    done
done

for mode in 0 1; do
    run_case "$mode" "$output/scale-$mode.log" TestWSMuxPrototypeCarrierScale

    # Keep tracing and profiling overhead out of the paired results.
    BP_LOCAL_BATCH_PROTOTYPE="$mode" strace -f -c -e trace=write,writev,sendto,sendmsg,sendmmsg \
        -o "$output/syscalls-$mode.txt" "$scratch/wssmux-batch" -test.v -test.timeout=60s \
        -test.run '^TestWSMuxPrototypeSmallFrames$' > "$output/traced-small-$mode.log" 2>&1 || {
            cat "$output/traced-small-$mode.log"
            exit 1
        }
    printf '\nWrite and send syscalls (batching=%s)\n' "$mode"
    cat "$output/syscalls-$mode.txt"

    run_case "$mode" "$output/profile-mixed-$mode.log" TestWSMuxPrototypeMixed \
        -test.cpuprofile="$output/mixed-$mode.pprof"
    # Cumulative TLS-stack samples and flat crypto/memmove samples.
    go tool pprof -top -cum -show='^crypto/tls\.' "$scratch/wssmux-batch" "$output/mixed-$mode.pprof" > "$output/tls-cpu-$mode.txt"
    go tool pprof -top -show='^crypto/|memmove' "$scratch/wssmux-batch" "$output/mixed-$mode.pprof" > "$output/crypto-copy-cpu-$mode.txt"
done

python3 tools/wssmuxbatch/compare.py "$output"
