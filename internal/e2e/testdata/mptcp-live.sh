#!/usr/bin/env bash
# Run under: sudo env TESTBIN=... W=... unshare --net --mount --fork bash ...
set -euo pipefail
: "${TESTBIN:?absolute network test binary}" "${W:?private temporary state directory}"
mount --make-rprivate /
mkdir -p /run/netns "$W"
mount -t tmpfs tmpfs /run/netns
cleanup() {
  for ns in bpclient bpserver; do
    ip netns pids "$ns" 2>/dev/null | xargs -r kill 2>/dev/null || true
    ip netns del "$ns" 2>/dev/null || true
  done
}
trap cleanup EXIT
ip netns add bpclient
ip netns add bpserver
for path in 1 2; do
  ip link add "c$path" type veth peer name "s$path"
  ip link set "c$path" netns bpclient
  ip link set "s$path" netns bpserver
  subnet=$((220 + path))
  ip -n bpclient addr add "10.$subnet.0.1/24" dev "c$path"
  ip -n bpserver addr add "10.$subnet.0.2/24" dev "s$path"
  ip -n bpclient link set "c$path" up
  ip -n bpserver link set "s$path" up
done
for ns in bpclient bpserver; do
  ip -n "$ns" link set lo up
  ip netns exec "$ns" sysctl -qw net.mptcp.enabled=1
  ip netns exec "$ns" ip mptcp limits set subflows 4 add_addr_accepted 4
done
ip netns exec bpclient ip mptcp endpoint add 10.222.0.1 dev c2 subflow fullmesh
ip netns exec bpserver ip mptcp endpoint add 10.222.0.2 dev s2 signal
if [[ ${BP_MUX_PATHS:-0} == 1 ]]; then
  if [[ ${BP_MATRIX:-0} == 1 ]]; then
    export BP_MUX_STREAMS=${BP_MUX_STREAMS:-8} BP_MUX_DURATION=${BP_MUX_DURATION:-5s} BP_WORKLOAD=${BP_WORKLOAD:-mixed} BP_MBPS=${BP_MBPS:-100}
    for path in 1 2; do
      rate=100mbit delay=5ms
      if [[ $path == 2 ]]; then rate=40mbit delay=20ms; fi
      for side in client server; do
        ip netns exec "bp$side" tc qdisc replace dev "${side:0:1}$path" root netem limit 128 delay "$delay" 1ms loss 0.1% rate "$rate"
      done
    done
    for mode in wssmux tcp-tls mptcp-tls mptcpmux; do
      ip netns exec bpclient "$TESTBIN" -test.run "^TestMPTCPTransportMatrix$/^$mode$" -test.v -test.timeout "${BP_TIMEOUT:-2m}"
      for side in client server; do ip netns exec "bp$side" tc -s qdisc show; done
    done
    exit 0
  fi
  export BP_MUX_STREAMS=16 BP_MUX_DURATION=6s BP_MUX_SIZE=16384 GOMAXPROCS=4
  for scenario in equal asymmetric; do
    echo "SCENARIO $scenario"
    for path in 1 2; do
      delay=5ms loss=0%
      if [[ $scenario == asymmetric && $path == 2 ]]; then
        delay=15ms loss=0.1%
      fi
      for side in client server; do
        dev=${side:0:1}$path
        ip netns exec "bp$side" tc qdisc replace dev "$dev" root netem limit 128 delay "$delay" loss "$loss" rate 60mbit
      done
    done
    for mode in wssmux tcp-tls tcp-tuned mptcpmux; do
      echo "CARRIER $mode"
      ip netns exec bpclient "$TESTBIN" -test.run "^TestMuxTwoPaths$/^$mode$" -test.v -test.timeout 45s
      for side in client server; do
        ip netns exec "bp$side" tc -s qdisc show
      done
    done
  done
  exit 0
fi
ip netns exec bpserver env BP_MPTCP_ROLE=server BP_MPTCP_STATE="$W" "$TESTBIN" -test.run '^TestMPTCPLiveNamespacePeer$' -test.v >"$W/server.log" 2>&1 &
server=$!
for i in {1..100}; do [[ -f "$W/ready" ]] && break; sleep .1; done
test -f "$W/ready" || { cat "$W/server.log"; exit 1; }
ip netns exec bpclient env BP_MPTCP_ROLE=client BP_MPTCP_STATE="$W" "$TESTBIN" -test.run '^TestMPTCPLiveNamespacePeer$' -test.v >"$W/client.log" 2>&1 &
client=$!
subflows=0
for i in {1..100}; do
  subflows=$(ip netns exec bpclient ss -tnH state established '( dport = :45000 )' | wc -l)
  [[ -f "$W/negotiated" && "$subflows" -ge 2 ]] && break
  sleep .1
done
ip netns exec bpclient ss -tni '( dport = :45000 )'
[[ -f "$W/negotiated" && "$subflows" -ge 2 ]] || { cat "$W/client.log"; echo 'No independent second subflow'; exit 1; }
ip -n bpclient link set c1 down
touch "$W/primary-down"
if [[ ${BP_RESTORE:-0} == 1 ]]; then
  sleep 1
  ip -n bpclient link set c1 up
  touch "$W/restored"
fi
if ! wait "$client"; then cat "$W/client.log" "$W/server.log"; exit 1; fi
if ! wait "$server"; then cat "$W/server.log"; exit 1; fi
cat "$W/client.log" "$W/server.log"
echo 'RESULT OK: negotiated MPTCP, multiple subflows, same connection survived primary-path outage'
