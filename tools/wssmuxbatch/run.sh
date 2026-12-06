#!/usr/bin/env bash
set -euo pipefail

repo=$(git rev-parse --show-toplevel)
output=$(realpath -m "${1:?pass an output directory}")
mkdir -p "$output"
scratch=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/backpack-batch.XXXXXXXX")
git -C "$repo" archive HEAD | tar -xf - -C "$scratch"

cd "$scratch"
version=$(go list -m -f '{{.Version}}' github.com/xtaci/smux)
if [[ "$version" != v1.5.60 ]]; then
    printf 'The experiment patch targets smux v1.5.60, found %s\n' "$version" >&2
    exit 1
fi
go mod download "github.com/xtaci/smux@$version"
cp -R "$(go env GOMODCACHE)/github.com/xtaci/smux@$version" smux-prototype
chmod -R u+w smux-prototype
git apply tools/wssmuxbatch/experiment.patch
go mod edit -replace=github.com/xtaci/smux=./smux-prototype

export GOMAXPROCS=4 BP_WSSMUX_BOUNDED=1 BP_WSSMUX_CHURN=1 BP_RESOURCE_BENCHMARK=1
export BP_RESOURCE_IDLE_CONNECTIONS=64 BP_RESOURCE_ROUNDS=3 BP_RESOURCE_TARGET_MBPS=200
go test -c -o "$scratch/wssmux-batch" ./internal/e2e
BP_LOCAL_BATCH_PROTOTYPE=1 "$scratch/wssmux-batch" -test.v -test.timeout=90s \
    -test.run '^(TestWSMuxCarriesTrafficThroughAFramingProxy|TestWSMuxNegotiatedVersionsCarryRealTraffic|TestWSMuxHalfCloseTimeoutClosesIdleForward|TestWSSMuxReplacesOneFailedDataCarrierDuringTraffic)$' \
    | tee "$output/compatibility.log"

for workload in small churn mixed; do
    case "$workload" in
        small) test=TestWSMuxPrototypeSmallFrames ;;
        churn) test=TestWSMuxConnectionChurnProfile ;;
        mixed) test=TestWSMuxResourceProfile ;;
    esac
    for pair in 0 1 2 3 4 5; do
        modes=(0 1)
        if (( pair % 2 == 1 )); then modes=(1 0); fi
        for mode in "${modes[@]}"; do
            file="$output/$workload-$pair-$mode.log"
            BP_LOCAL_BATCH_PROTOTYPE="$mode" "$scratch/wssmux-batch" -test.v -test.timeout=60s -test.run "^$test$" > "$file" 2>&1 || {
                cat "$file"
                exit 1
            }
            grep -E 'SMALL |CHURN |RESOURCE_MIXED |PROTOTYPE ' "$file"
        done
    done
done

# These traced runs count writes/sends across the whole process. Keep them out
# of the paired CPU and latency results because tracing perturbs the workload.
for mode in 0 1; do
    BP_LOCAL_BATCH_PROTOTYPE="$mode" strace -f -c -e trace=write,writev,sendto,sendmsg,sendmmsg \
        -o "$output/syscalls-$mode.txt" "$scratch/wssmux-batch" -test.v -test.timeout=60s \
        -test.run '^TestWSMuxPrototypeSmallFrames$' > "$output/traced-small-$mode.log" 2>&1
    printf '\nWrite and send syscalls (batching=%s)\n' "$mode"
    cat "$output/syscalls-$mode.txt"
done

python3 tools/wssmuxbatch/compare.py "$output"
