# Multipath TCP

Native reverse `tcp`, `stealth` and `tcpmux` tunnels can request Linux MPTCP
with `mptcp = true` in their `[server]` and `[client]` tables. It affects the
tunnel sockets only; backend connections and forwarded entry sockets retain
ordinary TCP. Existing configurations do not request MPTCP.

Both machines need a kernel supporting MPTCP for negotiation to succeed. Go
falls back to ordinary TCP when the kernel or peer does not support it. The
client and server count negotiation results in the snapshot's `mptcp` section.
Compatibility warnings include the first failure and powers of two thereafter.
An MPTCP connection can still have only one subflow: additional independent
interfaces, addresses and Linux path-manager configuration are required to
gain path diversity. The MPTCP option does not configure routing, MPTCP sysctls
or path-manager endpoints.

Managed helpers, outbound proxies and other transports reject `mptcp`: a
setting on their loopback connection would not enable MPTCP on the Internet
connection that the helper owns. The setting is preserved by normal edits.

Verify negotiation and sustained data on the actual path. Then remove one
configured path while traffic is flowing and verify the remaining subflow.
MPTCP is not a reachability workaround for a destination blocked on every path.

The isolated Linux CI test creates two independent veth networks, configures
namespace-local MPTCP endpoints, requires at least two TCP subflows, removes
the primary interface, and verifies sustained bytes on the same connection.
It does not alter the runner host's sysctls or routing.

## WSSMux over MPTCP

To keep WebSocket framing and WSS credentials, select
`transport = "wssmux-mptcp"` on both Linux peers. Omit `mptcp` and
`mptcp_required`. This experimental transport requires negotiated MPTCP
on a direct connection. Remove any proxy, managed helper and
`fallback_transports` first. See the [deployment example](../tools/hybrid/README.md)
for subflow checks and pool settings. Ordinary `wssmux` uses TCP.

## Experimental strict reverse transport

See the [adaptive admission and deployment guide](mptcp-admission.md) and
[engineering report](mptcp-validation.md) for the current changes and limits.

Use `transport = "mptcpmux"` on both peers in manually managed TOML.
This is an experimental engine option, excluded from transport fallback
chains. It does not change WSSMux or the compatibility switch above.
Use a fresh private token on both hosts. Replace the examples and paths.

```toml
[server]
bind_addr = "0.0.0.0:8443"
transport = "mptcpmux"
token = "REPLACE_WITH_RANDOM_SHARED_SECRET"
tls_cert = "/etc/backpack/server-chain.pem"
tls_key = "/etc/backpack/server.key"
mux_version = 2
ports = ["9000=127.0.0.1:9000"]
```

```toml
[client]
remote_addr = "192.0.2.10:8443"
transport = "mptcpmux"
server_name = "tunnel.example.org"
wss_ca_file = "/etc/backpack/ca.pem"
token = "REPLACE_WITH_RANDOM_SHARED_SECRET"
mux_version = 2
connection_pool = 2
dial_timeout = 10
```

Omit `wss_ca_file` for system trust. Here a supplied PEM bundle replaces
system roots. The reference identity defaults to the primary address host
and remains fixed across backup addresses. The certificate must cover
that name or IP SAN. Restart the process to reload certificate files.
No managed helper, proxy, legacy pool, automatic certificate, smux v1 or
transport rotation is supported. Address retries retain the strict policy.

### Design and operating limits

Go's [dialer and listener](https://go.dev/src/net/mptcpsock_linux.go)
may transparently retry with TCP. The native tunnel socket path requests
multipath on every dial and listen. A listener must report IPPROTO_MPTCP.
Each accepted or dialed connection must report that protocol, a remote key,
no fallback flag and at least one established TCP subflow through
[Linux socket diagnostics](https://www.mptcp.dev/mptcp-info.html).
Unknown, truncated or unsupported diagnostics fail closed. The parser
accepts up to 32 subflow records per socket. Verification runs before
and after TLS and every two seconds thereafter. A kernel state change
between probes can take up to one interval to detect.

One crypto/tls session wraps each logical socket. Go selects TLS 1.3
suites and randomness. Handshake budgets are ten seconds on the server
and `dial_timeout` on the client, separate from the dial budget. Control
authenticates the token and issues a nonce. Pool connections prove that
nonce inside TLS before smux v2 starts. The reverse TCPMux generation
owns cancellation, keepalives, backoff, stream deadlines and pool refill.
A subflow can disappear without changing TLS keys or smux state. Total
socket loss terminates affected streams. New connections can recover,
and there is no replay of application bytes.

The existing smux scheduler, stream windows and shared receive credit
remain in force. `mux_framesize`, `mux_recievebuffer` (existing spelling),
`mux_streambuffer`, `mux_con`, `connection_pool` and server connection
limits determine memory exposure. The shared credit can overshoot by a
frame. Budget per session, including socket queues and goroutine stacks.
`mss`, `so_rcvbuf`, `so_sndbuf` and TCP buffer pinning use the existing
socket paths. Keep kernel autotuning unless profiles justify changing it.
Linux retains control of congestion and scheduling across subflows.
The strict smux sender batches ready frames as described below.

### Linux deployment and diagnostics

Target Ubuntu 24.04 with CONFIG_MPTCP, iproute2 and working routes for
each independent address pair. Check both network namespaces before use.

```sh
sysctl net.mptcp.enabled net.ipv4.tcp_congestion_control
ip mptcp limits show
ip mptcp endpoint show
ss -Mnti
ss -nti
nstat -az | grep MPTcpExt
```

Enable `net.mptcp.enabled=1` in the test namespace. Follow the
[kernel path manager guide](https://docs.kernel.org/networking/mptcp.html).
For an isolated two-network example see
[the namespace fixture](../internal/e2e/testdata/mptcp-live.sh).
Both peers allow additional subflows and ADD_ADDR. The server signals
its second address and the client uses a subflow endpoint with fullmesh.
The kernel handles routing, congestion control, scheduling and reinjection.
BackPack makes no path manager changes. One established subflow satisfies
strict negotiation. Multiple established paths can still carry unequal
traffic or remain idle.

The health snapshot's `mptcpmux` section reports active verified sockets,
per-socket established paths with TCP acknowledged/received bytes and
retransmissions, streams, receive credit use, backpressure, process CPU
seconds, negotiation and TLS failures, dial/monitor errors and control
reconnections. The existing runtime section supplies heap, FD and goroutine
counts. MP_JOIN error counters, when available, cover the whole network
namespace. The kernel can reorder path records. On Linux 6.5+ the watcher pairs counters by socket-local ID. Use `ss -nti` tuples and
interface counters for attribution across changes. ESTABLISHED alone
cannot establish that a path is carrying traffic.

### Reproducing the evaluation

```sh
BP_REQUIRE_MPTCP=1 go test -race ./cmd ./internal/mptcpmux ./internal/e2e \
  -run 'Test(MPTCPMux|OnlyEstablished|StrictTransport|HandshakeRequiresVerified|SilentPeerReleases)' -count=1 -timeout 3m
go test -c -o "$PWD/network.test" ./internal/utils/network
sudo env BP_MPTCP_TLS=1 TESTBIN="$PWD/network.test" W="$(mktemp -d)" \
  timeout 60s unshare --net --mount --fork bash internal/e2e/testdata/mptcp-live.sh
export GOMAXPROCS=4
for n in 128 25000 50000; do
  BP_MUX_STREAMS=$n BP_MUX_DURATION=10s ./network.test -test.run '^TestMuxCarrierComparison$' -test.v -test.timeout 4m
done
```

Each case opens one loopback session and N logical streams. The default
workload sends 64 bytes and checks the echo on each worker. Mbps counts
both payload directions. The timer includes draining outstanding replies.
Latency uses a bounded ring per worker. CPU covers both peers. Go heap at
the end of the run differs from peak RSS. File descriptors and goroutines
are sampled halfway through. The workload excludes backend sockets, token
exchange and initial handshakes. Use Linux for CPU and FD measurements.

For bulk traffic try `BP_MUX_SIZE=65536` at 128 streams. Use
`BP_MUX_CHURN=1` for short connections. For a 24-hour soak per mode set
`BP_MUX_DURATION=24h` and `-test.timeout 75h`, recording RSS, FD and
goroutine trends externally. Repeat with a controlled cgroup memory
budget. For syscall counts run a separate `strace -fc` pass. Compare
`nstat -az` and `tc -s qdisc` before and after each run in a private
namespace. Add delay and loss with netem only on the fixture veth links.
Capture CPU, heap, mutex and blocking profiles in separate runs before
proposing any data path optimization.

### Profiling and the opt-in sender

The [initial Linux profiles](https://github.com/dr-hoseyn/BackPack/actions/runs/49032080453/job/150818231804)
used 128 workers. With 64-byte echoes, 47.81% of CPU samples landed in
Linux Syscall6 and the TLS write stack accounted for 45.33% cumulatively.
Those samples overlap. For 64 KiB echoes, Syscall6 accounted for 53.68%.
Mutex profiles did not isolate one application lock as the main bottleneck.
Block profiles include expected channel waits. Heap profiles showed large
test payloads, so this change leaves the ownership of pooled data intact.

The strict sender takes up to 16 ready frames in the existing round-robin
order under one queue lock. It never waits to fill a batch. It encodes at
most 16 KiB per group, allowing a larger individual frame to pass alone.
The scratch buffer is reused and sized to the larger of that limit and
one configured frame with its header. Each writer receives its result
after the carrier write, including a partial payload count on short writes.
The smux payload reservation limit is unchanged. The sender also uses
asynchronous window updates, control reads under receive pressure and
the existing record alignment helper with an eight-byte smux header.
WSSMux keeps its own vector sender. The TCP TLS variant with the same
tuning exists only in tests.

[Follow-up profiles](https://github.com/dr-hoseyn/BackPack/actions/runs/49032454434/job/150819500571)
showed Syscall6 at 16.11% and 32.69% respectively. These are sample
shares on different runners, not counts of kernel calls or a causal
breakdown of the speedup. Use the same-run comparison for throughput.

```sh
# Use the network.test binary compiled above.
for size in 64 65536; do
  BP_MUX_AB=1 BP_MUX_STREAMS=128 BP_MUX_SIZE=$size BP_MUX_DURATION=4s \
    ./network.test -test.run '^TestMuxCarrierComparison$' -test.v -test.count 2 -test.timeout 2m
done
sudo env BP_MUX_PATHS=1 TESTBIN="$PWD/network.test" W="$(mktemp -d)" \
  timeout 180s unshare --net --mount --fork bash internal/e2e/testdata/mptcp-live.sh
```

The second command uses a listener created on a thread in the server
network namespace and runs the dialer in the client namespace. Each
veth direction has a 60 Mbit/s netem rate and a 128-packet queue.
The equal case has 5 ms delay each way. The asymmetric case adds
10 ms delay and 0.1% random loss each way on link two. TCP uses link
one. MPTCP must establish at least two subflows on both ends. The log
includes per-subflow counters halfway through, and cumulative qdisc
statistics after each mode. Compare successive counters within one
scenario. Each mode uses 16 streams and 16 KiB echoes for six seconds.
Combined request and response Mbps can exceed one direction's rate.
The experiment does not model independent physical uplinks.


### Sender comparison

The [first paired run](https://github.com/dr-hoseyn/BackPack/actions/runs/49032454434/job/150819503813)
completed the loopback A/B step. Its earlier network step failed because
only one subflow was established. The fixture now keeps the listener open
for late MP_JOINs. Exclude that failed trial from multi-path analysis.

In two four-second trials with 128 workers and 64-byte echoes, MPTCP
rose from 116.99 and 123.25 Mbps to 218.48 and 217.66 Mbps. Tuned TCP
reached 225.33 and 219.62 Mbps. The shared sender improvements explain
the small-message result better than the presence of multiple paths.
At 64 KiB, MPTCP varied from 10.35 to 14.17 Gbps with a p99 outlier
of 95 ms. The original sender recorded 12.68 and 12.74 Gbps.
WSSMux reached 14.90 and 14.89 Gbps. No consistent bulk win was observed.

The [updated concurrency test](https://github.com/dr-hoseyn/BackPack/actions/runs/49032454434/job/150819500657)
used a separate runner and 64-byte echoes. The 50K MPTCP case reached
89.99 Mbps and 1.32 s p99 with 372 MiB ending heap, compared with
60.06 Mbps, 3.08 s and 350 MiB for WSSMux. Compare only within a run.
These short results do not establish production capacity.

### Original loopback results before batching

[Ubuntu 24.04 run, commit aeffc597](https://github.com/dr-hoseyn/BackPack/actions/runs/49031077926/job/150815035100)
used four Go processors, a 10-second send window, 64-byte requests and one
MPTCP subflow. Each row is a single sample. Units for CPU are process
seconds per decimal GB and heap is MiB. Latencies are milliseconds.

| Streams | Mode | Mbps | CPU s/GB | Heap | Allocs/op | p50 | p95 | p99 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 128 | WSSMux | 50.57 | 449.8 | 3.50 | 1.46 | 2.59 | 4.27 | 5.24 |
| 128 | TCP TLS | 52.00 | 439.9 | 3.33 | 0.37 | 2.44 | 4.02 | 4.83 |
| 128 | MPTCP TLS | 44.09 | 500.5 | 2.53 | 0.34 | 2.91 | 4.81 | 5.68 |
| 25000 | WSSMux | 49.58 | 541.0 | 179.47 | 2.24 | 614 | 1231 | 1753 |
| 25000 | TCP TLS | 53.38 | 494.6 | 173.88 | 1.11 | 596 | 1159 | 1692 |
| 25000 | MPTCP TLS | 42.62 | 608.0 | 172.75 | 1.34 | 684 | 1338 | 1948 |
| 50000 | WSSMux | 44.82 | 595.4 | 350.26 | 3.24 | 1355 | 2682 | 3896 |
| 50000 | TCP TLS | 49.32 | 530.0 | 340.06 | 1.95 | 1192 | 2360 | 3484 |
| 50000 | MPTCP TLS | 39.12 | 667.8 | 339.70 | 3.02 | 1428 | 2754 | 3920 |

At 50K, MPTCP delivered about 21% less throughput and consumed about 26%
more CPU per GB than TCP TLS. Its small heap difference is inconclusive.
All three took seconds at p99. The workload held about 100K goroutines
and 11–12 descriptors at midpoint. An actual deployment also needs user
and backend sockets. This baseline predates sender tuning.
Use the worker counts above for this run. The initial benchmark omitted
smux registration in its diagnostic snapshot, which therefore reported
zero streams even though every worker completed an echo.



### Relay scheduling and limits

Strict sessions share the WSSMux balanced queue, slow-open retry, pending request
repair, frame-sized relay buffers with a per-session budget, and bounded UDP
queues. The client limits concurrent setup to 16 dials and uses the adaptive
pool policy. The server checks smux receive pressure. WebSocket framing and
TCP-specific socket tuning stay on their original transports.

The existing client `wsmux_max_sessions` bounds pending and live data sessions.
Server `wssmux_max_sessions` bounds admitted data sessions after authentication.
Set both at least as high as `connection_pool` and leave room for growth.
Zero keeps the default behavior. Optional `half_close_timeout` on either side
limits idle time in seconds after a half-close. Data progress is tracked per
stream even in batched TLS writes.

Run `BP_MUX_QUALITY=1 BP_MUX_MODE=mptcpmux go test ./internal/e2e -run '^TestMuxRelayQuality$' -count=1 -v`
on Linux with MPTCP enabled. Repeat with `wssmux`. This loopback test measures
verified echo payload once per round trip across eight bulk flows plus latency
on new 64-byte requests. The namespace experiments measure carrier performance
on two virtual paths separately.

### Readiness

The [initial Linux test](https://github.com/dr-hoseyn/BackPack/actions/runs/49030813364/job/150814083654)
verified concurrent forwarding under race detection and same-stream
survival after primary interface loss. The second reported path grew
from 31 to 116853 acknowledged bytes. This is a short failover test.
Production approval still requires sustained independent-path throughput,
24-hour stability, memory pressure, loss and leak evidence. No default
transport change or capacity recommendation follows from loopback.



## خلاصهٔ فارسی

<div dir="rtl">

با `mptcp = true` در هر دو سر TCP، stealth یا tcpmux می‌توان MPTCP لینوکس را
درخواست کرد. در نبود پشتیبانی کرنل یا طرف مقابل، اتصال TCP معمولی باقی می‌ماند.
چندمسیره‌شدن واقعی نیاز به آدرس، مسیر و تنظیم endpoint مستقل در لینوکس دارد؛
این گزینه آن تنظیمات را خودکار تغییر نمی‌دهد. نتیجهٔ مذاکره در سرور
و کلاینت به‌صورت شمارنده در فایل سنجه‌ها ثبت می‌شود. هشدار بازگشت به TCP نیز محدود شده است.

حالت آزمایشی `mptcpmux` را در دو سمت جداگانه تنظیم کنید. در این حالت
گواهی معتبر، توکن خصوصی، TLS 1.3 و حداقل یک زیرجریان تأییدشده لازم است.
بازگشت به TCP عادی مجاز نیست. بقای اتصال هنگام قطع مسیر اصلی در محیط
آزمایش بررسی شد. پایداری ۲۴ ساعته و برتری سرعت هنوز اثبات نشده‌اند.

</div>

*Last verified against Backpack v1.31.0 (2026-12-20)*
