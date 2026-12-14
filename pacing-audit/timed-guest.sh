mkdir -p /var /etc /lib64 /run/netns
ln -s /run /var/run
echo '127.0.0.1 localhost' >/etc/hosts
echo 'hosts: files dns' >/etc/nsswitch.conf
modprobe veth
modprobe tcp_bbr
cat /proc/sys/net/ipv4/tcp_available_congestion_control
export BP_REQUIRE_MPTCP=1 GOMAXPROCS=8
chmod +x ./*.test
uname -a
cat /proc/sys/net/mptcp/enabled
ip mptcp limits show
dmesg | grep 'MPTCP token hash table'
export HY_ISOLATED=1 GOMAXPROCS=8 HY_CARRIERS=3 HY_FRAME_SIZE=65535 HY_CASES=all HY_REPS=3
ip netns add outer
export HY_BIN=/work/net.test
HY_BULK_COMPARE=1 HY_AUDIT_CC=bbr HY_PROFILES='clean mild medium severe hold10 hold25' ip netns exec outer sh ./controlled_lab.sh audit
