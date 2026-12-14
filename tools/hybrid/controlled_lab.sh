#!/bin/sh
# Only inside a disposable guest or fresh network and mount namespaces.
# Usage: HY_ISOLATED=1 HY_BIN=/path/to/net.test sh controlled_lab.sh loss
set -eu
[ "${HY_ISOLATED:-}" = 1 ] || exit 2
: "${HY_BIN:=$PWD/net.test}"
[ -x "$HY_BIN" ] || exit 2
[ "$(ls /sys/class/net)" = lo ] || { echo "expected isolated namespace with loopback only"; exit 2; }
export HY_ISOLATED HY_SINGLE_PATH=1 BP_REQUIRE_MPTCP=1 GOMAXPROCS=8 GOGC=100
export HY_STREAM_WINDOW=1048576 HY_FRAME_SIZE=65535 HY_CARRIERS=14
export BP_HYBRID_SHORT_WRITES=1 BP_HYBRID_GROW_WINDOW=1
export HY_CASE HY_N HY_SIZE HY_TIME HY_MODE HY_LAB_LOSS HY_LAB_SEED
ulimit -n 131072
if [ "${1:-}" != audit ]; then HY_AUDIT_CC=cubic; fi
export HY_AUDIT_CC="${HY_AUDIT_CC:-cubic}"
case "$HY_AUDIT_CC" in cubic|bbr) ;; *) exit 2;; esac
export HY_CHECK_CUBIC=1 BP_HYBRID_AUTO=1 BP_HYBRID_COMPACT=1 HY_PILOT=1
export HY_LAB_LOSS="" HY_LAB_SEED=""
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
    echo "$HY_AUDIT_CC" >/proc/sys/net/ipv4/tcp_congestion_control
    test "$(cat /proc/sys/net/ipv4/tcp_congestion_control)" = "$HY_AUDIT_CC"
    test "$(cat /proc/sys/net/ipv4/tcp_rto_min_us)" = 200000'
  seed=$((rep*113+52))
  if [ "$side" = server ]; then seed=$((seed+523)); fi
  case "$profile" in
   audit)
    ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay "$delay" "$jitter" loss "$loss%" rate 60mbit seed "$seed";;
   loss)
    ip netns exec "$ns" sh -ec 'echo 3 > /proc/sys/net/ipv4/tcp_recovery'
    ip -n "$ns" route replace 10.221.0.0/24 dev "$dev" rto_min 10ms
    ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay 46500us 2ms loss 5% rate 60mbit seed "$seed";;
   paths)
    ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay 10ms rate 60mbit;;
   digest)
    ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay 46500us 2ms loss 1% rate 60mbit seed "$seed";;
  esac
  ip -n "$ns" route show
  ip netns exec "$ns" tc qdisc show dev "$dev"
 done
 if [ "$HY_SINGLE_PATH" = 0 ]; then
  ip link add c2 type veth peer name s2
  for side in client server; do
   ns=bp$side
   dev=c2 host=1
   if [ "$side" = server ]; then dev=s2 host=2; fi
   ip link set "$dev" netns "$ns"
   ip -n "$ns" addr add "10.222.0.$host/24" dev "$dev"
   ip -n "$ns" link set "$dev" up
   ip -n "$ns" mptcp limits set subflows 1 add_addr_accepted 1
   ip netns exec "$ns" tc qdisc replace dev "$dev" root netem delay 10ms rate 60mbit
   ip netns exec "$ns" tc qdisc show dev "$dev"
  done
  ip -n bpserver mptcp endpoint add 10.222.0.2 dev s2 signal
 fi
}
case "${1:-}" in
 audit) . ./transport_audit.sh;;
 paths) reps="561 562 563";;
 loss) reps="511 512 513";;
 download) reps="521 522 523";;
 paced) reps="531 532 533";;
 upload) reps="551 552 553";;
 digest) reps="541 542 543";;
 *) exit 2;;
esac
profile=$1 HY_CASE=$1 HY_N=16 HY_SIZE=4096 HY_TIME=5s
testname=TestHybridSample
case "$HY_CASE" in
 paths) HY_CASE=download HY_CARRIERS=3;;
 loss) HY_TIME=7s;;
 paced) HY_CARRIERS=2;;
 download|upload) HY_CARRIERS=3 HY_SIZE=65536;;
 digest) HY_CARRIERS=1 HY_N=1 HY_SIZE=1048576 HY_TIME=10s testname=TestHybridDigest;;
esac
failed=0
for rep in $reps; do
 case "$rep" in
  *1) modes="hybrid wssmux hybrid-old mptcpmux mptcp";;
  *2) modes="mptcp mptcpmux hybrid-old wssmux hybrid";;
  *3) modes="hybrid-old mptcp hybrid wssmux mptcpmux";;
 esac
 case "$HY_CASE" in
  download|upload)
   case "$rep" in
    *1) modes="hybrid wssmux hybrid-old small mptcpmux mptcp";;
    *2) modes="mptcp mptcpmux small hybrid-old wssmux hybrid";;
    *3) modes="small mptcp hybrid wssmux hybrid-old mptcpmux";;
   esac;;
 esac
 if [ "$profile" = paths ]; then
  case "$rep" in
   561) modes="hybrid dual wssmux";;
   562) modes="dual wssmux hybrid";;
   563) modes="wssmux hybrid dual";;
  esac
 fi
 for arm in $modes; do
  HY_MODE=$arm HY_STREAM_WINDOW=1048576 HY_SINGLE_PATH=1
  if [ "$arm" = dual ];then HY_MODE=hybrid HY_SINGLE_PATH=0;fi
  echo "ARM $arm $profile"
  if [ "$arm" = small ]; then HY_MODE=hybrid HY_STREAM_WINDOW=262144;fi
  echo "WINDOW $HY_STREAM_WINDOW"
  echo "BEGIN $rep $HY_CASE $HY_MODE $HY_N $HY_SIZE $HY_TIME"
  setup
  rc=0
  timeout -s KILL 120 ip netns exec bpclient "$HY_BIN" -test.run "^$testname$" -test.v -test.timeout=110s || rc=$?
  for ns in bpclient bpserver; do
   ip -n "$ns" -s link show
   if [ "$rc" != 0 ];then ip netns exec "$ns" grep '^MPTcpExt:' /proc/net/netstat;fi
  done
  cleanup
  echo "END $rep $HY_CASE $HY_MODE $rc"
  if [ "$rc" != 0 ]; then failed=1; fi
 done
done
echo SUITE_DONE
exit "$failed"
