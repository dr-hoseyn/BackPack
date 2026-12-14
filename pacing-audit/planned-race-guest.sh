mkdir -p /var /etc /lib64 /run/netns
ln -s /run /var/run
echo '127.0.0.1 localhost' >/etc/hosts
echo 'hosts: files dns' >/etc/nsswitch.conf
modprobe veth
modprobe tcp_bbr
export BP_REQUIRE_MPTCP=1 GOMAXPROCS=8
chmod +x ./*.test
uname -a
cat /proc/sys/net/mptcp/enabled
ip mptcp limits show
mkdir -p /etc/backpack
ln -s /work/review-glibc/ld-linux-x86-64.so.2 /lib64/ld-linux-x86-64.so.2
chmod +x /work/review-glibc/ld-linux-x86-64.so.2
failed=0
run() {
 echo RUN "$@"
 LD_LIBRARY_PATH=/work/review-glibc:$LD_LIBRARY_PATH "./$1.test" -test.run="$2" -test.v -test.short -test.timeout=200s
 rc=$?
 echo STATUS "$1" "$rc"
 if [ "$rc" != 0 ]; then failed=1; fi
}

export BP_HYBRID_OWN_MEDIUM=1 BP_HYBRID_DIRECT=1 BP_HYBRID_YIELD=responder BP_HYBRID_SHORT_WRITES=1 BP_HYBRID_GROW_WINDOW=1 BP_HYBRID_HEALTH=1 BP_HYBRID_COMPACT=1 BP_HYBRID_CC=cubic
export SMUX_SHAPER_STRESS=1
run smux '^Test'
run client '^Test(HybridAuto|MuxPoolTracks|WSSMuxGrowth|WSSMuxCPUHeadroom|WSSMuxPoolReady|WSSMuxRefills|ARetirement)'
run network '^Test(Hybrid|WSMux|WSSMux|MuxWrite|WatchedMux|StrictTransport|MPTCP|TcpDialer|TCPDialer|Congestion)'
LD_LIBRARY_PATH=/work/review-glibc:$LD_LIBRARY_PATH ./smux.test -test.run '^TestHybrid(Auto|Medium|Owned|Direct|Yield|Compact|Tiny|BulkStart)' -test.count=10 -test.v -test.timeout=120s || failed=1
ip netns add outer
export HY_ISOLATED=1 HY_BIN=/work/network.test HY_PROFILES='regress returncut' HY_AUDIT_CC=bbr
LD_LIBRARY_PATH=/work/review-glibc:$LD_LIBRARY_PATH ip netns exec outer sh ./controlled_lab.sh audit || failed=1
if [ -x ./e2e.test ];then
 ./e2e.test -test.run '^TestAServerOutlivesItsClientsWithoutLeaking$/^(ws|wssmux)$' -test.v -test.count=3 -test.timeout=150s || failed=1
else
 echo E2E_BUILD_MISSING
 failed=1
fi
./long.test -test.run '^Test8GBTransferV[12]$' -test.v -test.timeout=150s || failed=1
exit "$failed"
