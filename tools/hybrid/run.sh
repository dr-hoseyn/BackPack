#!/usr/bin/env bash
# Launch as an ordinary user from a trusted checkout. Only the private
# network fixture and test binary require Linux namespace privileges.
set -euo pipefail
cd "$(dirname "$0")/../.."
out=${1:-"hybrid-$(date -u +%Y%m%dT%H%M%SZ)"}
mkdir "$out"
out=$(cd "$out" && pwd)
export GOMAXPROCS=${GOMAXPROCS:-2}
export HY_SECONDS=${HY_SECONDS:-2} HY_REPS=${HY_REPS:-3}
export HY_FRAME_SIZE=${HY_FRAME_SIZE:-16384}
export HY_CARRIERS=${HY_CARRIERS:-1}
export HY_CARRIER_SWEEP=${HY_CARRIER_SWEEP:-0}
if [[ "$HY_CARRIER_SWEEP" = 1 ]]; then
 export HY_REPS=3 HY_CASES="bulk c25k"
fi
export HY_AB=${HY_AB:-0}
export HY_CASES=${HY_CASES:-all} GOGC=${GOGC:-100}
{
 if git rev-parse --verify HEAD 2>/dev/null; then
  git status --short --untracked-files=no
 elif [[ -f REVISION ]]; then
  cat REVISION
 else
  echo "Source revision unavailable"
 fi
 go version
 go env GOOS GOARCH GOAMD64 GOFLAGS
 printf 'CGO_ENABLED=0 go test -c ./internal/utils/network\n'
 printf 'GOMAXPROCS=%s GOGC=%s HY_SECONDS=%s HY_REPS=%s HY_CASES=%s\n' "$GOMAXPROCS" "$GOGC" "$HY_SECONDS" "$HY_REPS" "$HY_CASES"
 echo "HY_FRAME_SIZE=$HY_FRAME_SIZE"
 echo "HY_CARRIERS=$HY_CARRIERS"
 echo "HY_AB=$HY_AB"
 uname -a
} >"$out/build.txt"
CGO_ENABLED=0 go test -c -o "$out/net.test" ./internal/utils/network >"$out/build.log" 2>&1 || { cat "$out/build.log"; exit 1; }
go version -m "$out/net.test" >>"$out/build.txt"
sha256sum "$out/net.test" >>"$out/build.txt"
priv=()
if (( EUID != 0 )); then priv=(sudo); fi
rc=0
"${priv[@]}" unshare --net --mount --fork env HY_ISOLATED=1 HY_BIN="$out/net.test" \
 HY_CARRIER_SWEEP="$HY_CARRIER_SWEEP" HY_CARRIERS="$HY_CARRIERS" HY_FRAME_SIZE="$HY_FRAME_SIZE" HY_AB="$HY_AB" HY_SECONDS="$HY_SECONDS" HY_REPS="$HY_REPS" HY_CASES="$HY_CASES" \
 GOGC="$GOGC" GOMAXPROCS="$GOMAXPROCS" sh tools/hybrid/suite.sh >"$out/raw.log" 2>&1 || rc=$?
if [[ "$HY_CARRIER_SWEEP" = 1 ]]; then
 python3 tools/hybrid/carriers.py "$out" "$out/raw.log" || rc=1
else
 python3 tools/hybrid/report.py "$out" "$out/raw.log" || rc=1
fi
exit "$rc"
