#!/usr/bin/env bash
# Run from the repository root. CI can override the output directory.
set -euo pipefail

mode=${1:?usage: bash tools/testing/check.sh fast|test|race|coverage|audit|fuzz|bench|soak}
out=${TEST_OUTPUT_DIR:-dist/test-results}
mkdir -p "$out"
out=$(cd "$out" && pwd)
report=tools/testing/report.py

run_tests() {
    local name=$1 status=0
    shift
    go test -json "$@" > "$out/$name.jsonl" || status=$?
    python3 "$report" tests "$out/$name.jsonl"
    return "$status"
}

case "$mode" in
    fast)
        unformatted=$(gofmt -l .)
        if [[ -n $unformatted ]]; then
            printf 'Run gofmt on these files:\n%s\n' "$unformatted" >&2
            exit 1
        fi
        go mod verify
        go vet ./...
        go build -o "$out/backpack" .
        module=$(go list -m)
        list=$(go list ./...)
        packages=()
        while IFS= read -r pkg; do
            if [[ $pkg != "$module/internal/e2e" ]]; then
                packages+=("$pkg")
            fi
        done <<< "$list"
        run_tests fast -short -timeout=8m "${packages[@]}"
        ;;
    test)
        # Allocation and time budgets run without contention from other packages.
        run_tests test -skip '^TestThePacketPathStaysWithinBudget$' -timeout=20m ./...
        run_tests packet-budget -run '^TestThePacketPathStaysWithinBudget$' -count=1 -timeout=2m ./internal/tunnel/l3
        ;;
    race)
        run_tests race -race -timeout=20m ./...
        ;;
    coverage)
        rm -f -- "$out/coverage.out"
        run_tests coverage -coverpkg=./... -coverprofile="$out/coverage.out" -timeout=20m ./...
        go tool cover -func="$out/coverage.out" > "$out/coverage-functions.txt"
        python3 "$report" coverage "$out" "$(go list -m)"
        ;;
    audit)
        status=0
        go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./... || status=$?
        go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./... || status=$?
        exit "$status"
        ;;
    fuzz)
        # List first to discover new targets and avoid accidentally fuzzing none.
        for pkg in ./config ./internal/tunnel/l3 ./internal/utils/network ./internal/manage; do
            targets=$(go test "$pkg" -list '^Fuzz$|^Fuzz[[:upper:]]' -vet=off)
            while IFS= read -r target; do
                [[ "$target" =~ ^Fuzz[[:alnum:]_]+$ ]] || continue
                go test "$pkg" -run '^$' -fuzz "^$target$" -fuzztime "${FUZZ_TIME:-3s}" -parallel=2 -timeout=5m
            done <<< "$targets"
        done
        ;;
    bench)
        packages=(
            ./internal/nativeudp ./internal/tunnel/l3 ./internal/utils/handlers
            ./internal/utils/network ./internal/server/transport ./internal/client/transport
        )
        go version > "$out/benchmark-environment.txt"
        go env GOOS GOARCH >> "$out/benchmark-environment.txt"
        git rev-parse HEAD >> "$out/benchmark-environment.txt"
        # Separate warm-up, then collect independent samples on the same runner.
        benchmarks='^Benchmark(NativeUDPEncryptedSend|PacketRoundTripFullMTU|AdaptiveRelayBufferPair|DatagramReceiveBuffer|WSMuxCarrierSelection|RawUDPConnectedCopy)$'
        go test -run '^$' -bench "$benchmarks" -p=1 -cpu=2 -benchtime=100ms "${packages[@]}"
        go test -run '^$' -bench "$benchmarks" -p=1 -cpu=2 -benchmem -benchtime=500ms -count=5 -timeout=10m "${packages[@]}" |
            tee "$out/benchmark.txt"
        go test -run '^$' -bench '^BenchmarkPacketRoundTripFullMTU$' -cpu=2 -benchtime=2s \
            -o "$out/l3.test" -cpuprofile "$out/l3.cpu.pprof" -memprofile "$out/l3.mem.pprof" ./internal/tunnel/l3
        ;;
    soak)
        export BACKPACK_SOAK_SECONDS=${BACKPACK_SOAK_SECONDS:-120}
        run_tests soak -count=1 -run '^TestASustainedRunDoesNotLeak$' -timeout=10m ./internal/e2e
        ;;
    *)
        printf 'Unknown validation tier %s\n' "$mode" >&2
        exit 2
        ;;
esac
