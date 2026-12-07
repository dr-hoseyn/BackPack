#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$1"
out="$2"
cd "$work"
stdlib="$(go env GOROOT)/src/crypto/tls"
utls="$(go list -m -f '{{.Dir}}' github.com/refraction-networking/utls)"
cp -R "$utls" "$work/utls-scratch"
chmod -R u+w "$work/utls-scratch"
python3 "$here/overlay.py" "$work" "$stdlib" "$work/utls-scratch"
go mod edit -replace="github.com/refraction-networking/utls=$work/utls-scratch"
cp "$work/overlay.json" "$out/build-overlay.json"
for source in tls utls; do
  cp "$work/$source-conn.go" "$out/fixture/$source-conn-experiment.go.txt"
done
go test -c -overlay "$work/overlay.json" -o "$work/candidate.test" ./internal/e2e
go test -race -v -count=1 -overlay "$work/overlay.json" -run '^TestBackpackReady' \
  crypto/tls github.com/refraction-networking/utls | tee "$out/tls-correctness.log"
for variant in contiguous vector; do
  BP_READY_WRITE="$variant" go test -race -v -count=1 -timeout=6m -overlay "$work/overlay.json" \
    ./internal/utils/network ./internal/utils/handlers ./internal/client/transport ./internal/server/transport ./internal/e2e \
    -run '^(TestWSS|TestWSMux|TestWebSocket|TestMuxUpgrade|TestMuxSessionFailure)' \
    | tee "$out/wssmux-$variant-race.log"
done
