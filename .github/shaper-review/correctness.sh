set -euo pipefail

status=0
run() {
  "$@" || status=1
}

case "$1" in
  smux)
    git worktree add --detach "$RUNNER_TEMP/shaper-model-parent" "$PARENT_SHA"
    sed '/^func TestShaperQueuePoolClearsDrainedStream/,$d' third_party/smux/shaper_property_test.go \
      > "$RUNNER_TEMP/shaper-model-parent/third_party/smux/shaper_property_test.go"
    pushd "$RUNNER_TEMP/shaper-model-parent/third_party/smux"
    run go test -v -run '^TestShaperQueueMatchesSchedulingModel$' -count=5 -timeout=90s
    popd
    cd third_party/smux
    export SMUX_SHAPER_STRESS=1
    run go test -v ./... -count=1 -timeout=4m
    run go test -race -v ./... -count=2 -timeout=8m
    run go test -race -v -run '^Test(Shaper|SessionDiscardsDataAfterPeerFIN|StreamRecycleTokens|HalfClose|WriteV2|StreamReadCoalesced)' -count=30 -timeout=4m
    ;;
  wssmux)
    run go test -v ./internal/controlwire ./internal/utils/network ./internal/utils/handlers \
      ./internal/client/transport ./internal/server/transport -count=1 -timeout=5m
    pattern='^(TestWSS|TestWSMux|TestWebSocket|TestAWSS|TestMuxUpgrade|TestTLSTransports|TestMuxCapacityGrows|TestMuxSessionFailure|TestShortWriteWaitsBehindLessBulkOnOneWSSMuxCarrier)'
    run go test -race -v ./internal/controlwire ./internal/utils/network ./internal/utils/handlers \
      ./internal/client/transport ./internal/server/transport ./internal/e2e -run "$pattern" -count=3 -timeout=7m
    run go test -race -v ./internal/e2e -run '^TestForwardedUDPWorksOnEveryTransport$/^wssmux$' -count=3 -timeout=2m
    run go test -race -v ./internal/e2e -run '^TestTransport(CarriesData|ConcurrentConnections)$/^wsmux$' -count=3 -timeout=2m
    run env BP_WSSMUX_CHURN=1 BP_RESOURCE_BENCHMARK=1 BP_WSSMUX_BOUNDED=1 BP_RESOURCE_IDLE_CONNECTIONS=32 \
      BP_RESOURCE_ROUNDS=8 BP_RESOURCE_RETIREMENT=1 BP_WSSMUX_RETIREMENT_ACTIVE=1 \
      go test -v ./internal/e2e -run '^TestWSMux(ConnectionChurnProfile|ResourceProfile|PoolRetiresAfterLoadWithoutDisconnectingQuietUser)$' -count=1 -timeout=4m
    run env BP_WSSMUX_SCALE_SOAK=1 BP_WSSMUX_SOAK_USERS=1000 BP_WSSMUX_SOAK_SECONDS=60 \
      go test -v ./internal/e2e -run '^TestWSSMuxScaleSoak$' -count=1 -timeout=4m
    ;;
  netem)
    if ! command -v ethtool >/dev/null; then
      sudo apt-get update -qq
      sudo apt-get install -y -qq ethtool
    fi
    sudo modprobe ifb
    go test -c -o "$RUNNER_TEMP/shaper-e2e" ./internal/e2e
    nettest() {
      local pattern="$1"
      shift
      sudo env GOMAXPROCS=4 BP_ASYMMETRIC_NETNS=1 BIN="$RUNNER_TEMP/shaper-e2e" TEST_PATTERN="$pattern" "$@" \
        unshare --net -- bash -eu -c 'ip link set lo up; exec "$BIN" -test.run "$TEST_PATTERN" -test.v -test.timeout 2m'
    }
    run nettest '^TestWSSMuxWANImpairmentScopesPeerPortToTunnel$'
    run nettest '^TestWSSMuxReplacesOneFailedDataCarrierDuringTraffic$' BP_WSSMUX_RECOVERY_NETEM=1
    for scenario in near jitter loss multiple; do
      run nettest '^TestWSMuxAsymmetricCarriers$' BP_ASYMMETRIC_SCENARIO="$scenario" BP_ASYMMETRIC_SEED=42
    done
    for loss in 0% 0.1%; do
      run nettest '^TestWSSMuxBidirectionalStress$' BP_WSSMUX_STRESS=1 BP_WSSMUX_STRESS_DURATION=24s BP_WSSMUX_STRESS_LOSS="$loss"
    done
    ;;
esac
exit "$status"
