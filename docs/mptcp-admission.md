# Operating strict MPTCP multiplexing

Experimental. Start with the [complete TLS and token examples](mptcp.md).
The following additional keys go inside the corresponding existing tables.
These local controls need no wire negotiation. Both peers must select
`transport = "mptcpmux"`. Restart the affected service after a config edit.

```toml
[server]
mptcp_scheduler = "adaptive"
mptcp_interactive_port = 9000
mptcp_congestion = "cubic"
mptcp_receive_budget = 536870912
mux_recievebuffer = 33554432
wssmux_max_sessions = 12

[client]
mptcp_congestion = "cubic"
mptcp_receive_budget = 536870912
mux_recievebuffer = 33554432
connection_pool = 2
wsmux_max_sessions = 12
```

Omit the congestion setting to inherit the socket configuration. A requested
algorithm must be a nonempty kernel name of at most 15 ASCII letters, digits,
underscores or hyphens. The socket must accept it and report it back before
TLS starts. An unavailable or forbidden algorithm fails connection setup.
`congestion_control` shows the reported choice, when readable.

## Scheduling boundary

The server assigns a new logical TCP stream to one eligible, authenticated
smux session. Each such session is a single ordered TLS 1.3 connection.
Existing streams stay on their original socket. Linux owns TCP congestion
control, MP_JOIN, packet scheduling and reinjection. See the
[Linux MPTCP architecture](https://docs.kernel.org/networking/mptcp.html)
and [subflow diagnostics](https://www.mptcp.dev/mptcp-info.html).
A userspace application cannot select a subflow with an ordinary TLS write.

| Server setting | New stream preference |
| --- | --- |
| `adaptive` or omitted | Combine SRTT, RTT variation, pressure, estimated rate and active work. A matching forwarded TCP port favors lower delay and fewer bulk streams. Port zero disables the hint. |
| `min-rtt` | Lowest pressure-adjusted delay with a small load correction. |
| `throughput` | Fewer active streams per unit of estimated capacity. |
| `congestion` | Prefer spare congestion window, smaller queues and fewer retransmissions. |
| `backup` | Prefer sockets with at least two usable paths of weight 60 or higher, retaining single-path alternatives. |

All modes penalize impaired sockets and prefer those with available smux
receive credit. The best remaining socket can still win when every candidate
is under pressure. No data duplication or stream migration occurs. An active
connection can still experience head-of-line blocking.

Every two seconds the existing per-socket watcher publishes one immutable
sample. Admission reads it without issuing syscalls. Linux 6.5+ provides
paired IDs and TCP counters in one `MPTCP_FULL_INFO` request. Older kernels
can supply the verified `MPTCP_TCPINFO` prefix without stable identity.
There are no cross-sample rates on that path. Invalid lengths, duplicate
IDs, missing peer keys, no established subflow and TCP fallback fail closed.
Non-Linux hosts reject the strict transport.

A zero send window with pending work indicates receiver pressure. Two
intervals without acknowledged progress despite outstanding sends and an
open window indicate a suspected stall. An idle path does not accumulate
stall strikes. Two intervals below half the recent transmit rate with
queued bytes indicate degradation. Loss, congestion state, retransmissions,
a full congestion window and large queues also influence the score.
A latency spike only reduces weight. Recovery adds up to 20 points per
sample. Stale samples older than six seconds lose priority. These are
heuristics and need workload-specific validation.

## Resource bounds and failure handling

A positive `mptcp_receive_budget` limits the number of admitted sessions to
`floor(budget / (mux_recievebuffer + 65535))` with a maximum of 65536.
A lower explicit session cap wins. The example admits 12 sessions. The extra
65535 bytes cover a peer's final full frame. A client budget below the warm
pool fails validation. Zero keeps the existing session settings. Configure
both ends to avoid repeated attempts beyond server capacity.

This bounds shared smux receive credit per generation. Plan separately for
socket memory, queued writes, TLS state, per-stream buffers, admission,
pending handshakes and overlapping shutdown. Use `so_sndbuf` and `so_rcvbuf`
only after measuring kernel autotuning. Linux applies supported socket
settings to its subflows. There is no separate per-path application queue or
hard physical memory guarantee. Use a cgroup memory limit for the process.
The shared relay buffer growth policy, smux window control, pending dial cap
and reconnect backoff are unchanged.

Losing one path leaves the authenticated socket in service while a verified
subflow remains. A complete socket failure closes its streams. Replacement
sessions accept new work. Shutdown follows the existing generation and session
ownership rules. A stream may be cut short during shutdown or control loss.

## Ubuntu 24.04 checklist

Run in each tunnel's network namespace. The installed kernel and its
configuration determine available features.

```sh
uname -r
grep CONFIG_MPTCP /boot/config-"$(uname -r)"
sysctl net.mptcp.enabled net.ipv4.tcp_congestion_control
sysctl net.ipv4.tcp_available_congestion_control net.ipv4.tcp_allowed_congestion_control
ls /proc/sys/net/mptcp
ip mptcp limits show
ip mptcp endpoint show
ip rule show
ip route get 192.0.2.10 from 192.0.2.20
ss -Mnti
ss -nti
nstat -az | grep MPTcpExt
```

Check `pm_type` or `path_manager` and `scheduler` where exposed. Use the
in-kernel path manager for the fixtures. Allow enough additional subflows
and accepted addresses on both ends. Check the return route for every
address pair. Source-specific routing tables may be necessary when uplinks
have different gateways. Binding the whole connection to one interface
can prevent diversity. Bind each endpoint to its own device where possible.
Allow the service TCP port on each intended link. NAT, asymmetric filtering
and middleboxes can strip TCP options or make advertised addresses unusable.
Verify MP_CAPABLE and MP_JOIN on the actual links. Monitor joins separately
from application reachability. Preserve normal certificate and hostname
verification. Keep snapshots private because they contain socket addresses.

## Optional Linux endpoint manager

The BackPack process never changes host routes, endpoints or sysctls.
`tools/mptcp/endpoint.py` is a separate Python 3.11+ operator tool for one
**dedicated named client network namespace** with the kernel path manager.
It manages a single explicitly reserved secondary address and ID. This is
namespace-wide. Never share that namespace or ID with other applications,
other managers or manual endpoint edits. Use the [ip-mptcp
reference](https://man7.org/linux/man-pages/man8/ip-mptcp.8.html) to
inspect limits and endpoints first.

```sh
python3 tools/mptcp/endpoint.py --snapshot /run/example/tunnel.metrics.json \
  --namespace bpclient --dev wan2 --source 192.0.2.20 --peer 192.0.2.10 --id 7
```

Use the actual client snapshot path and peer address. This command only
prints proposed actions. Append `--apply` to permit endpoint changes in the
named namespace with sufficient privileges. Use a trusted snapshot directory
and a single writer. Stop with SIGTERM. The endpoint stays configured on exit.
Inspect ownership before removing it manually after stopping the tunnel.

The helper checks the assigned address, device and route. An active snapshot
triggers addition as a backup. Two distinct busy observations promote it.
Four quiet ones demote it. Four empty snapshots allow deletion. A stopped
process with no fresh snapshots cannot trigger removal. Busy means stalled,
congested, degraded or at least 100 Mbps in either measured direction on any
subflow. The helper limits input to 4 MiB and 4096 sockets, ignores repeated
samples, rejects stale input and exits after six consecutive errors with
bounded jittered backoff. Actual MP_JOIN completion and re-establishment
depend on Linux and the peer. The endpoint's backup flag is a policy hint.
The socket diagnostics do not reveal authoritative per-subflow backup flags.

## Reading the snapshot

The `mptcpmux` section reports active sockets, rejected fallbacks, TLS and
connection failures and process CPU seconds. Each live socket reports
scheduler admissions, receive credit, observed path creation and retirement,
stalls and progress after events. Use differences between samples on the same
socket to estimate rates. `last_progress_delay_ms` measures the time from
an observed change to a later sample showing progress. Idle time and sampling
delay are included. It cannot establish exact failover latency.

Per-path TX counts acknowledged bytes. RX counts received bytes. RTT and
RTT variation are in microseconds. The latter is a TCP variability estimate.
`retransmit_ppm` is a bounded retransmission-to-data-segment ratio, not a
direct measurement of packet loss. `notsent_bytes` is unsent data. Kernel
delivery rate can be stale on idle links. Path identity is socket-local.
The runtime section provides heap, descriptor and goroutine counts.
Compatibility-mode `mptcp = true` reports its own negotiation totals under
`mptcp`. WSSMux does not enable these policies.

## خلاصهٔ فارسی

<div dir="rtl">

برای استفاده از این مسیر آزمایشی، در هر دو سمت «mptcpmux» را با گواهی معتبر،
توکن خصوصی و نسخهٔ دوم smux تنظیم کنید. گزینهٔ زمان‌بند در سرور روی پذیرش
جریان‌های جدید اثر می‌گذارد و کرنل لینوکس بسته‌ها را بین زیرجریان‌ها توزیع
می‌کند. بودجهٔ دریافت، مجموع اعتبار بافرهای smux را محدود می‌کند. برای کل
حافظهٔ فرایند باید محدودیت جداگانه در نظر گرفت. ابزار اختیاری مدیریت مسیر
فقط برای فضای نام شبکهٔ اختصاصی است و به‌صورت پیش‌فرض تغییری اعمال نمی‌کند.
در حالت سخت‌گیرانه، بازگشت به TCP معمولی باعث رد اتصال می‌شود.

</div>

*Last verified against Backpack v1.31.0 (2026-12-20)*
