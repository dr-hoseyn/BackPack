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

export SMUX_SHAPER_STRESS=1
run smux '^Test'
run network '^Test(WSMux|WSSMux|MuxWrite|WatchedMux|WebSocket)'
export BP_WSSMUX_BATCH=1
run network '^Test(WSMux|WSSMux|MuxWrite|WatchedMux|WebSocket)'
./e2e.test -test.run '^TestAServerOutlivesItsClientsWithoutLeaking$/^(ws|wssmux)$' -test.v -test.count=3 -test.timeout=150s || failed=1
exit "$failed"
