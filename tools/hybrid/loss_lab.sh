#!/bin/sh
# Only inside a disposable guest or fresh network and mount namespaces.
# Usage: HY_ISOLATED=1 HY_BIN=/path/to/net.test sh loss_lab.sh
set -eu
[ "${HY_ISOLATED:-}" = 1 ] || exit 2
: "${HY_BIN:=$PWD/net.test}"
[ -x "$HY_BIN" ] || exit 2
[ "$(ls /sys/class/net)" = lo ] || { echo "expected isolated namespace with loopback only"; exit 2; }
export HY_ISOLATED HY_SINGLE_PATH=1 BP_REQUIRE_MPTCP=1 GOMAXPROCS=8 GOGC=100
export HY_STREAM_WINDOW=1048576 HY_FRAME_SIZE=65535 HY_CARRIERS=8
export BP_HYBRID_SHORT_WRITES=1 BP_HYBRID_GROW_WINDOW=1
export HY_CASE HY_N HY_SIZE HY_TIME HY_MODE HY_LAB_LOSS HY_LAB_SEED
ulimit -n 131072
mount --make-rprivate /
mkdir -p /run/netns
mount -t tmpfs tmpfs /run/netns
uname -a
tc -V
cleanup() {
 for ns in bpclient bpserver; do ip netns del "$ns" 2>/dev/null || true; done
}
trap cleanup EXIT
setup() {
 ip netns add bpclient
 ip netns add bpserver
 ip link add c1 type veth peer name s1
 for side in client server; do
  ns=bp$side
  dev=c1 host=1
  if [ "$side" = server ]; then dev=s1 host=2; fi
  ip link set "$dev" netns "$ns"
  ip -n "$ns" addr add "10.221.0.$host/24" dev "$dev"
  ip -n "$ns" link set "$dev" up
  ip -n "$ns" link set lo up
  ip netns exec "$ns" sh -ec '
    echo 1 >/proc/sys/net/mptcp/enabled
    echo "1024 65535" >/proc/sys/net/ipv4/ip_local_port_range
    ip mptcp limits set subflows 0 add_addr_accepted 0
    cat /proc/sys/net/ipv4/tcp_available_congestion_control
    test "$(cat /proc/sys/net/ipv4/tcp_rto_min_us)" = 200000'
  if [ "$rto" = 40 ]; then
   ip -n "$ns" route replace 10.221.0.0/24 dev "$dev" rto_min 40ms
   ip -n "$ns" route show | grep 'rto_min lock 40ms'
  fi
  if [ "$HY_CASE" = download ]; then
   ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay 46500us rate 500mbit
  else
   ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay 4ms 2ms rate 60mbit
  fi
 done
}
failed=0
for rep in 10 11 12; do
 case "$rep" in
  10) modes="wssmux mptcp hybrid mptcpmux"; profiles="40-0 40-1 200-5 40-5 wan" ;;
  11) modes="hybrid mptcpmux wssmux mptcp"; profiles="wan 40-5 200-5 40-1 40-0" ;;
  12) modes="mptcpmux hybrid mptcp wssmux"; profiles="200-5 wan 40-0 40-5 40-1" ;;
 esac
 HY_LAB_SEED=$((rep*113+52))
 for profile in $profiles; do
  HY_CASE=loss HY_N=16 HY_SIZE=4096 HY_TIME=5s
  rto=${profile%-*} HY_LAB_LOSS=${profile#*-}
  if [ "$profile" = wan ]; then
   HY_CASE=download HY_SIZE=65536 HY_LAB_LOSS="" rto=200
  fi
  for HY_MODE in $modes; do
   echo "ARM r$rto $HY_CARRIERS ${HY_LAB_LOSS:-wan}"
   echo "BEGIN $rep $HY_CASE $HY_MODE $HY_N $HY_SIZE $HY_TIME"
   setup
   rc=0
   timeout -s KILL 120 ip netns exec bpclient "$HY_BIN" -test.run '^TestHybridSample$' -test.v -test.timeout=110s || rc=$?
   for ns in bpclient bpserver; do ip -n "$ns" -s link show; done
   cleanup
   echo "END $rep $HY_CASE $HY_MODE $rc"
   if [ "$rc" != 0 ]; then failed=1; fi
  done
 done
done
echo SUITE_DONE
exit "$failed"
