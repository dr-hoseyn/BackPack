#!/bin/sh
# Execute ONLY inside a disposable network and mount namespace.
set -eu
: "${HY_REPS:=3}"
: "${HY_CARRIERS:=1}"
[ "$HY_CARRIERS" -ge 1 ] && [ "$HY_CARRIERS" -le 16 ] || exit 2
export HY_FRAME_SIZE=${HY_FRAME_SIZE:-16384}
export HY_CARRIERS
: "${HY_SECONDS:=3}"
: "${HY_BIN:=$PWD/net.test}"
export GOMAXPROCS=${GOMAXPROCS:-2}
[ "$HY_REPS" -ge 1 ] && [ "$HY_SECONDS" -ge 1 ] && [ "$HY_SECONDS" -le 480 ] || exit 2
[ "$HY_ISOLATED" = 1 ] || exit 2
ulimit -n 131072
mount --make-rprivate /
mkdir -p /run/netns
mount -t tmpfs tmpfs /run/netns
uname -a
grep -m1 flags /proc/cpuinfo || true
cat /proc/version
grep -m1 'model name' /proc/cpuinfo
grep 'MemTotal' /proc/meminfo
ip -V
tc -V
echo "HY_FRAME_SIZE=$HY_FRAME_SIZE"
echo "HY_CARRIERS=$HY_CARRIERS"
echo "GOMAXPROCS=$GOMAXPROCS reps=$HY_REPS seconds=$HY_SECONDS"
setup() {
 ip netns add bpclient
 ip netns add bpserver
 for i in 1 2; do
  ip link add "c$i" type veth peer name "s$i"
  ip link set "c$i" netns bpclient
  ip link set "s$i" netns bpserver
  ip -n bpclient addr add "10.22$i.0.1/24" dev "c$i"
  ip -n bpserver addr add "10.22$i.0.2/24" dev "s$i"
  ip -n bpclient link set "c$i" up
  ip -n bpserver link set "s$i" up
  for side in client server; do
   dev="$(printf %.1s "$side")$i"
   case "$HY_CASE" in
    loss) ip netns exec bp$side tc qdisc replace dev "$dev" root netem delay 4ms 2ms loss 0.2% rate 60mbit ;;
    unequal) ip netns exec bp$side tc qdisc replace dev "$dev" root netem delay "$((i*10-7))ms" rate 60mbit ;;
   esac
  done
 done
 for ns in bpclient bpserver; do
  ip -n "$ns" link set lo up
  ip netns exec "$ns" sh -ec '
    echo 1 >/proc/sys/net/mptcp/enabled
    echo "1024 65535" >/proc/sys/net/ipv4/ip_local_port_range
    ip mptcp limits set subflows 1 add_addr_accepted 1'
 done
 ip -n bpserver mptcp endpoint add 10.222.0.2 dev s2 signal
}
cleanup(){
 for ns in bpclient bpserver; do ip netns del "$ns" 2>/dev/null || true; done
}
trap cleanup EXIT
export HY_CASE HY_N HY_SIZE HY_TIME HY_MODE HY_ISOLATED
run(){
 HY_CASE=$1 HY_N=$2 HY_SIZE=$3 HY_TIME=${4:-${HY_SECONDS}}s
 case " ${HY_CASES:-all} " in *" all "*|*" $HY_CASE "*) ;; *)return 0;; esac
 for HY_MODE in $modes; do
  if [ "$HY_CASE" = gc ]; then export GOGC=25; else export GOGC="$normal_gc"; fi
  echo "BEGIN $rep $HY_CASE $HY_MODE $HY_N $HY_SIZE $HY_TIME"
  echo "GOGC=$GOGC"
  rc=0
  set +e
  (set -e; setup)
  rc=$?
  set -e
  if [ "$rc" = 0 ]; then
   timeout -s KILL 590 ip netns exec bpclient "$HY_BIN" -test.run '^TestHybridSample$' -test.v -test.timeout=575s || rc=$?
   for ns in bpclient bpserver; do
    ip -n "$ns" -s link show || true
    if [ "$rc" != 0 ]; then
     ip netns exec "$ns" grep '^MPTcpExt:' /proc/net/netstat || true
    fi
   done
  fi
  cleanup
  echo "END $rep $HY_CASE $HY_MODE $rc"
 done
}
if [ "${HY_VERIFY:-0}" = 1 ]; then
 HY_CASE=verify
 setup
 # Exercise the two-path tests before withdrawing the advertised address.
 HY_AUDIT=1 HY_REJOIN=1 timeout -k 5s 180s ip netns exec bpclient "$HY_BIN" -test.run '^TestHybrid(CarrierFailure|CancelChurn|Rejoin)$' -test.v -test.timeout=165s
 ip -n bpserver mptcp endpoint flush
 HY_CASE=digest HY_MODE=hybrid HY_SINGLE_PATH=1 HY_DIGEST_CUT=1 timeout -k 5s 100s ip netns exec bpclient "$HY_BIN" -test.run '^TestHybridDigest(ReturnCut)?$' -test.v -test.timeout=90s
 exit 0
fi
if [ "${HY_REJOIN:-0}" = 1 ]; then
 HY_CASE=rejoin
 setup
 timeout -s KILL 90 ip netns exec bpclient "$HY_BIN" -test.run '^TestHybridRejoin$' -test.v -test.timeout=80s
 exit 0
fi
normal_gc=${GOGC:-100}
if [ "${HY_CARRIER_SWEEP:-0}" = 1 ]; then
 modes=hybrid
 rep=1
 HY_CASES="bulk c25k"
 for order in '1 2 4 6 8 12 16' '16 12 8 6 4 2 1' '6 2 12 4 16 1 8'; do
  for HY_CARRIERS in $order; do
   echo "HY_CARRIERS=$HY_CARRIERS"
   run bulk 16 65536
   run c25k 25000 64
  done
  rep=$((rep+1))
 done
 echo SUITE_DONE
 exit 0
fi
rep=1
while [ "$rep" -le "$HY_REPS" ]; do
 case $((rep%4)) in
  1)modes="wssmux mptcp hybrid mptcpmux";;
  2)modes="mptcp mptcpmux wssmux hybrid";;
  3)modes="hybrid wssmux mptcpmux mptcp";;
  0)modes="mptcpmux hybrid mptcp wssmux";;
 esac
 if [ "${HY_AB:-0}" = 1 ]; then
  if [ $((rep%2)) = 1 ]; then modes="hybrid-old hybrid"; else modes="hybrid hybrid-old"; fi
 fi
 run single 1 65536
 run uploadSingle 1 65536
 run downloadSingle 1 65536
 run upload 16 65536
 run download 16 65536
 run multi 32 16384
 run mixed 32 65536
 run paced 8 4096
 run pacedSingle 1 65536
 run pacedBulk 16 65536
 run pacedNear 16 65536
 run idle 1000 64
 run churn 8 512
 run gc 128 16384
 run loss 16 16384
 run unequal 16 16384
 run failure 8 4096 8
 run bulk 16 65536
 run sustained 16 65536 20
 run c100 100 64
 run c1k 1000 64
 run c10k 10000 64
 run paced25k 25000 64
 run c25k 25000 64
 rep=$((rep+1))
done
echo SUITE_DONE
