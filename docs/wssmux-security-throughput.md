# WSS Mux authentication, framing and capacity

New WS Mux/WSS Mux peers negotiate the standard `binary` WebSocket subprotocol
and carry smux bytes in RFC 6455 binary messages. Frames retain client masking;
control frames and message boundaries are processed by Gorilla. The stream
adapter has no batching timer, uses the existing pooled 64 KiB writers, and
does not enable per-message compression for already encrypted proxy traffic.
The adapter exposes smux's scatter/gather interface: the mux header and payload
share one message without a private 64 KiB staging buffer per physical session.
The pooled writer fits a maximum smux payload plus its eight-byte header, so
maximum-size payloads do not create a second tiny WebSocket fragment.
Direct WS/WSS peers use the same negotiated framing.

An older peer that does not acknowledge `binary` retains its raw wire format.
This preserves rolling upgrades; it does **not** make a legacy raw connection
compatible with a proxy that parses WebSocket messages. Upgrade both peers
before relying on message-aware proxy/CDN interoperability. No new subprotocol
is sent on the reverse control channel, which already uses real WebSockets.

## Server authentication and upgrade order

WSS endpoints, including a WSS fallback, reject an empty token or the public
built-in compatibility token. A known default lets a probe compute both exporter
proofs and claim the tunnel; TLS cannot turn a public token into authentication.
Provision the same strong, independently generated private token on both peers.
The existing plain-TCP compatibility policy is unchanged.

Reverse WSS/WSS Mux now require a valid session-bound server proof on the very
first connection. Upgrade the server before the client. Self-signed direct
origins remain usable because both sides prove the high-entropy tunnel token
against the TLS exporter. A missing proof is no longer silently treated as an
old server, and restarting the client cannot erase an authentication requirement.

`simple_auth = true` is for a trusted TLS terminator. The client now verifies
the certificate and hostname **before** sending the bearer token. Public CA
certificates need no additional configuration. For a private CA/self-signed
origin, set `wss_ca_file` on the client to its trusted PEM CA/certificate. Roots
are loaded once per transport configuration; reload the client to apply changes.
`wss_server_name` selects the TLS name, SNI and HTTP Host when dialing an address literal, but
prefer a domain in `remote_addr` and an optional `edge_ip` override so Host and
SNI naturally name the same origin. CA paths are local to the client and must
be provisioned there; sharing a server setup link does not provision trust.

If a server cannot yet produce proofs, `wss_allow_legacy_server = true` is an
explicit temporary compatibility option. It also **requires verified TLS**,
even when `simple_auth` is false. A wrong proof is always rejected. There is no
option to send the bearer token to an unauthenticated TLS peer.

TLS termination breaks exporter binding across the proxy. Set `simple_auth`
on both sides of a trusted terminating proxy and verify its public certificate;
do not try to repair exporter binding by suppressing an authentication failure.
Use an actual web server/site when web responses are required; the built-in
decoy's nginx header does not emulate nginx's entire TLS/HTTP implementation.
Idle public HTTP keepalives are bounded at 75 seconds; upgraded WebSocket
connections are hijacked and are not expired by this HTTP timeout.
Static GET/HEAD, POST-to-missing and unsupported-method responses are checked
against nginx's static-handler behavior, including consistent 405 error pages.

## TLS and HTTP consistency

The reverse client pins uTLS's Chrome 133 preset and uses a matching Chrome UA,
instead of choosing inconsistent UA families and sending a custom user-id
header. This is a pinned implementation, not an automatically current browser.
Review the ClientHello and UA together when updating uTLS.

By default, direct peers still see the existing full HTTPS preset's ALPN offer.
An endpoint selecting h2 needs HTTP/1.1 fallback because this implementation does
not implement RFC 8441. That capability is cached for ten minutes, with at most
128 entries, keyed by origin, dial destination and TLS name; a handshake failure
invalidates it. Pool connections reuse the control connection's authenticated
decision. An unproven peer cannot populate the cache.

`wss_http11_only = true` offers HTTP/1.1 from the first handshake and removes
the unusable h2 probe. Chromium has an HTTP/1.1-only path for fresh WebSocket
sockets; claiming that a browser never produces that ALPN is incorrect.
See the [Chromium implementation](https://chromium.googlesource.com/chromium/src/+/1d8eb53fa47e49798dabd5d04460b1b8a0c163c7/net/http/http_stream_factory_job.cc).
This option is explicit so existing deployments retain their selected behavior.
It changes the ClientHello; neither ALPN choice proves resistance to blocking.
Both modes have TLS-handshake tests, and authentication is always independent.
The HTTP/1.1-only offer also removes the preset's h2-only ALPS extension.
Advertising application settings for an unoffered protocol conflicts with
[BoringSSL's ALPS contract](https://boringssl.googlesource.com/boringssl/+/HEAD/include/openssl/ssl.h).
A serialized-ClientHello regression test checks ALPN/ALPS consistency; the full
HTTPS preset retains its h2 settings.

These changes improve protocol consistency and authentication. They do not
guarantee resistance to traffic analysis or blocking. Timing, volume, endpoint
reputation and connection lifetime remain observable. HTTP headers and raw
application framing inside WSS are not visible to an ordinary passive observer
without TLS keys; a TLS terminator can inspect them.

## A bounded 600 Mbit/s starting profile

600 Mbit/s at 200 ms RTT has an aggregate bandwidth-delay product around 15 MB.
The following settings leave a 16 MiB per-stream window for that case, share
32 MiB of receive credit per physical session, and bound pool growth. They are
an opt-in starting point, not a WAN throughput promise or a new global preset.

Apply these on **both** sides:

```toml
transport = "wssmux"
nodelay = true
mux_version = 2
mux_framesize = 32768
mux_recievebuffer = 33554432
mux_streambuffer = 16777216
```

On the server, use `mux_con = 128`. On the client:

```toml
connection_pool = 8
wsmux_max_sessions = 16
aggressive_pool = false
so_pin_tcp = false
# Optional fresh-WebSocket ALPN; retains a Chrome 133 preset for other fields.
wss_http11_only = true
```

These are keys inside the existing `[server]` and `[client]` tables, not a
complete deployment configuration. Retain the existing token, addresses,
certificate settings and port mappings. In a client config the informational
`mux_session` key does not set server admission; `mux_con` belongs on the server.

With 16 physical sessions, nominal aggregate receive-window capacity is
512 MiB **per endpoint**, before TLS, relay, smux and kernel socket overhead.
Windows are allocated lazily; this is neither initial allocation nor an RSS
limit. At 128 streams/session, admission capacity is at most 2,048 streams;
raise the explicit ceiling/admission settings if measured concurrency needs it.
`wsmux_max_sessions = 0` retains existing demand-driven growth. Nonzero values
include pending dials and must be at least `connection_pool`. Existing edits
preserve these settings and the client trust settings.

Do not constrain idle users using a theoretical sum of maximum buffer sizes.
Measure resident memory and live workload. Conversely, a large lazy window
still costs real RAM if enough peers fill it. Existing safe idle retirement and
per-generation session accounting remain active. Pool growth does not move an
existing stream to a new TCP connection; TCP head-of-line blocking within each
physical session remains.

## Physical session limits and per-endpoint destinations

Control failover shares one dial budget across the configured
endpoints and reserves time for later candidates.

For a server-side physical session limit, set `wssmux_max_sessions` in
`[server]`. It includes pending data upgrades and established physical
sessions. Zero leaves the limit disabled. Allow at least the client's warm
pool and leave headroom for growth or make-before-break draining. The
Throughput profile warms 64 sessions, so a server ceiling of 64 leaves no
headroom. `mux_con` still controls the stream limit on each carrier.

WSSMux can override the TCP edge address and TLS/HTTP name separately for
each configured endpoint. Use the exact normalized hostname/IP and port
from `remote_addr` or `fallback_addrs`. An omitted field inherits the client
setting. The override applies to control, data and authenticated health
probes.

```toml
[client.wssmux_routes."backup.example.net:443"]
edge_ip = "2001:db8::10"
server_name = "origin.example.net"
```

## Reproducible verification

The transitive `klauspost/compress` dependency is pinned to 1.18.7 to include
[GHSA-259r-337f-4rfw](https://github.com/klauspost/compress/security/advisories/GHSA-259r-337f-4rfw)'s fix.
The advisory concerns S2 dictionary encoding; Backpack currently reaches this
module through uTLS's zstd dependency, not a confirmed attacker-controlled S2
encoding path. The patch removes the vulnerable dependency version without
claiming that the advisory was exploitable through this tunnel.

The `WSS Mux security and capacity` workflow runs race-checked authentication,
framing, message-aware proxy and reconnection regressions, then the bounded
profile's byte-verified download measurement with a 600 Mbit/s requested floor.
A separate workload holds 1,000 open users, paces offered application load at
600 Mbit/s in 32 KiB writes with a shared 64 KiB burst, and transfers payloads concurrently
and records CPU-seconds/application-GiB, sampled peak RSS and new-user p99 latency
throughout the bulk phase. The existing resource-comparison workflow also
measures unbounded bulk traffic and namespace-isolated delay/loss.
The quiet-user retirement test verifies that excess sessions disappear without
closing the remaining user. Logs are retained as workflow artifacts.

On a disposable Linux host, not a loaded production host:

```sh
BP_CAPACITY_BENCHMARK=1 BP_WSSMUX_BOUNDED=1 BP_CAPACITY_MIN_MBPS=600 \
  go test ./internal/e2e -run '^TestBulkProfileDownloadCapacity/wssmux$' -count=1 -v
BP_RESOURCE_BENCHMARK=1 BP_WSSMUX_BOUNDED=1 BP_RESOURCE_TARGET_MBPS=600 \
  go test ./internal/e2e -run '^TestWSMuxResourceProfile$' -count=1 -v
```

Loopback establishes host capacity and correctness, not the throughput or
detectability of an Iran/international path. Compare revisions at equal offered
load, runtime settings and CPU allocation; lower CPU caused by lower delivered
throughput is not an optimization. For delay/loss tests, use the existing
`BP_RESOURCE_NETEM` fixture only in a disposable network namespace: it changes
the namespace's loopback MTU, offloads and qdiscs.

## Carrier selection and cost

WSS Mux retains FIFO within each local request class. A configured interactive
port gets up to three consecutive admissions while an ordinary request is
waiting. The scheduler first looks for a ready, quiet carrier in the chosen
class and falls back to the shared pressure and readiness order.

The shared scheduler prefers lower TCP send pressure, then no recent bulk
activity, then the earliest ready carrier. A WSS Mux carrier can displace that
choice when its usable RTT is at least 25 ms and 25% lower and its send pressure
is no higher. Equal challenger RTTs are resolved by pressure, bulk activity and
readiness. Missing or expired RTT estimates leave the normal ordering in place.
On Linux, on-demand TCP_INFO observations are spaced at least 50 ms apart per
carrier. After the first sample, the scheduler smooths estimates and requires
two observations to confirm a change beyond the deadband. Estimates expire
after five seconds.

A selection copies ready carrier pointers in order under the queue mutex.
One caller ranks that snapshot outside the mutex, including any TCP_INFO calls,
while other callers can enqueue and update carrier readiness. The scheduler
checks the readiness version, request class and selected carrier before waking
the opener. The opener checks closed and draining state again before taking
the request. The snapshot takes linear work and space in the ready pool size.
Its storage is reused, and a readiness change during ranking can require
another pass. A slow sample still delays the current selection. The scheduler
steers new streams and leaves active streams on their original carrier.

The asymmetric benchmark workflow records three paired scheduler runs across
8, 32, 64 and 128 real TCP sockets with eight admission goroutines and
GOMAXPROCS 1, 2, 4 and 8. The scheduler fixture supplies controlled RTT values
while using the actual TCP_INFO pressure sampler. Reports include admission
and mutex wait p99, lock-hold p99, process CPU, TCP_INFO calls, allocation and
GC activity. The measurement mutex runs in the benchmark builds only.

The workflow also compares the pre-RTT baseline, the previous PR revision and
the updated Scheduler against equal and asymmetric emulated WAN paths. It
runs three matched seeds with rotation of revision order, eight persistent
bulk workers paced at 30 Mbit/s each, and eight short-probe workers. It reports first-reply p50, p95
and p99, verified bulk goodput and process CPU seconds per GiB of verified
one-direction payload. The per-path shaper is set to 500 Mbit/s and both
endpoints use the bounded throughput profile's larger mux windows. Goodput
is measured independently. Both endpoints and the test harness share one Linux
runner, so CPU includes all three. The fixture emulates path delay and shaping
locally. Hosted-runner results depend on CPU capacity and host scheduling.

### Scheduler benchmark results

The Linux benchmark compared the previous PR revision (`8fc72b8d`) with
`223727c9`. Each of the 32 size, RTT and GOMAXPROCS combinations has three
matched runs. The following percentages summarize the median matched
change for each combination.
[Raw scheduler results](https://github.com/dr-hoseyn/BackPack/actions/runs/46843871265)

- Lock-hold p99 fell in all 32 cases, by 27% to 68%, with a median reduction
  of 50%. Mutex-wait p99 fell by a median of 13%, with changes of -93% to 0%.
- Admission wait p99 changed by -0.4% to +51%, with a median increase of 12%.
  With 128 carriers, mixed RTT and GOMAXPROCS 4, the per-revision medians were
  40.3 to 50.9 µs for admission wait p99 and 4.24 to 2.97 µs for lock-hold p99.
- Median CPU time per admission increased 13%, with cases ranging from
  -0.3% to +36%. TCP_INFO calls per second changed by -6% to +5%. Calls per
  1,000 admissions increased by a median of 15% as admission throughput fell.
- Both revisions made two allocations per admission and used 96 to 98 bytes
  per admission. GC cycles per second changed by -25% to +0.1%, with a
  median reduction of 13%. Median GC pause time per admission changed by
  -0.3%, with individual cases ranging from -24% to +34%.

A repeat on another hosted runner recorded a 40% median reduction in
lock-hold p99 and a 74% increase in one case with 32 carriers, mixed RTT and
GOMAXPROCS 8. Its median CPU cost per admission rose 15%, and admission wait
p99 rose 13%.
[Repeat scheduler results](https://github.com/dr-hoseyn/BackPack/actions/runs/46841422394)

The lock data measures individual critical sections sampled at mutex
boundaries. Each decision can acquire the queue mutex more than once.
The workload is a saturated in-process queue benchmark with real loopback TCP
sockets. Its CPU and latency figures exclude stream opens and relaying.

### WAN benchmark results

A is the pre-RTT baseline (`5d3b9770`), B is the previous PR scheduler
(`8fc72b8d`), and C is the scheduler with ranking outside the queue mutex.
Every reported p50, p95 and p99 describes completed probes. Timeout counts
are reported separately.

The regional profile used a 10 ms target RTT on normal paths and 50 ms
on the impaired path. The equal profile configured all paths at 10 ms.
Across three matched seeds, all 18 trials sustained 232.6 to 239.9 Mbit/s
and all eight bulk workers completed and passed their terminal echoes.

- Equal RTT. A, B and C each sustained 239.9 Mbit/s. Median first-reply
  p50/p95/p99 in milliseconds was 10.82/12.59/13.62 for A,
  10.82/12.60/14.61 for B and 10.82/12.60/13.19 for C. Median CPU seconds
  per GiB was 39.73, 40.27 and 39.85. None of the 67,686 probes timed out.
- Asymmetric RTT. Median goodput was 232.88, 232.68 and 233.09 Mbit/s.
  Median first-reply p50/p95/p99 in milliseconds was 10.69/50.69/78.96
  for A, 11.02/12.74/15.47 for B and 10.93/12.76/17.45 for C. Median CPU
  seconds per GiB was 38.03, 39.63 and 39.53. A timed out on 94 of 13,516
  probes, B on 22 of 20,972 and C on 11 of 21,372. The asymmetric trials
  failed the workflow's zero-timeout check.
[Regional WAN results](https://github.com/dr-hoseyn/BackPack/actions/runs/46843871265)

With unpaced bidirectional bulk and the larger mux windows, the three
equal-RTT trial sets delivered 313 to 319 Mbit/s of verified payload in
one direction throughout the workload. Across the three seeds, median
first-reply p50/p95/p99 in milliseconds was 713/1,156/1,492 for A,
883/1,174/1,404 for B, and 735/1,201/1,838 for C. Median CPU seconds per
GiB was 33.51, 33.37 and 33.12 respectively. A, B and C recorded 119 of
995, 118 of 933 and 117 of 834 probe timeouts respectively. All eight bulk
workers completed in each trial. The run was stopped before the
asymmetric matrix was complete.
[Unpaced bulk results](https://github.com/dr-hoseyn/BackPack/actions/runs/46840082695)

At 40/120 ms target RTT with paced download, all three trial sets completed
measurement. Median first-reply p50/p95/p99 was 121/121/1,060 ms for A,
44/48/298 ms for B and 44/48/355 ms for C. Median verified goodput was
169, 182 and 169 Mbit/s. Median CPU seconds per GiB was 26.77, 28.80 and
28.41. All three revisions recorded probe timeouts and bulk-worker errors,
so these trials failed the workload integrity criteria.
[Higher-RTT paced results](https://github.com/dr-hoseyn/BackPack/actions/runs/46842973477)

### Regional WAN timeout investigation

In the regional WAN artifacts for revision C, all 11 two-second probe
deadlines matched late replies from the impaired carrier. The per-seed
counts were 4, 3 and 4. To resolve reused source ports in the old trace,
the match required a reply whose elapsed time was consistent with a probe
that timed out. Queue time was at most 1 ms, stream open at most 88 �s,
and target announcement at most 55 �s. First replies arrived 2.12 to
4.80 seconds after announcement. TCP SRTT at selection ranged from 27.5 to
43.1 ms. The server TCP not-sent queue was empty at selection and reply,
the socket retransmission counter was unchanged, and the impaired netem
queue reported no drops. This places the observed stall after admission on
the slow bulk path. The historical traces do not locate the downstream
stall within the client, relay or path.
[Regional traces](https://github.com/dr-hoseyn/BackPack/actions/runs/46843871265)

In the instrumented repeat, all 15 read deadlines across three seeds were
associated with the impaired carrier. The failed selections clustered
during the first second of the probes, immediately after the path delay
was installed. The scheduler used 5.1 to 33.3 ms of smoothed RTT for
those choices and measured zero send pressure, with 5 to 8 ready
carriers. The WAN fixture applies the impairment to active sockets after
warmup. The pair of scenarios exposes both the transition and the
steady interval after eight seconds of additional probes under bulk.
[Rerun with stage diagnostics](https://github.com/dr-hoseyn/BackPack/actions/runs/46848222220)


The opt-in loopback trace records a connection ID, each Carrier selection,
the RTT estimate and TCP pressure used by the scheduler, and pool counts.
Ready counts eligible workers with a free admission slot. Busy counts
live workers currently opening a stream or without a free slot. Closed
counts ended workers still registered during cleanup. The probe fixture
correlates these stages with the deadline and reports Queue Wait, Carrier
Unavailable, Write Timeout, Read Timeout or Probe Timeout, with totals by
carrier. A late reply remains a probe failure and consumes its trace.

The scheduler benchmark compares this change with the previous PR head,
using identical TCP sockets and fixtures. It reports calls to
`notifyBalanced`, snapshots, pointers copied, and retries per 1,000
admissions. A separate microbenchmark times the normal choice and RTT
preference using cached samples.

The independent duplex stress test keeps 128 WSSMux carriers open for
30 minutes per case. It keeps eight verified bulk streams active in both
directions, presents 40/120 ms target RTT concurrently, and runs four
consecutive churn phases with 8, 16, 32 and 64 workers. The workflow pairs
GOMAXPROCS 1, 2, 4 and 8 with 0% and 0.1% packet loss. It cuts one non-bulk
carrier while traffic is active and records replacement carriers. Each
case reports process CPU, CPU per GiB of verified payload, admission and
sampled queue-lock percentiles, peak RSS/heap/goroutines/FDs, GC pauses,
payload throughput and verified goodput by direction. CPU includes the
two endpoints and the test harness. The fixture enables diagnostic tracing
and lock sampling in these builds.

## Recovery, live diagnostics and planned drain

With two or more configured addresses, a WSS Mux data-dial round shares the
configured `dial_timeout`. It tries up to three routes with an initial quick
budget of up to 800 ms, adjusted for observed handshake times, then gives one
route that timed out any remaining budget. A short round can start a backup
while the preferred dial is still pending when both upgrade slots are
available. The backup slot advances through eligible routes within the round
deadline while the preferred dial keeps its own timeout. With one available
slot, the attempts share the remaining time sequentially. The first
successful upgrade wins and any competing attempt is canceled.
The control address stays in place. At most 16 WSS Mux upgrades are in flight
at a time, including requests from pool repair and the control channel.

Updated peers negotiate per-carrier idle retirement. After a peak, an unused
carrier can retire even while a different carrier still carries a long-lived
stream. The negotiated pool floor, open streams and queued users are preserved.
With a peer that does not acknowledge this behavior, retirement follows the
previous whole-tunnel activity rule.

Health distinguishes the authenticated control channel from data carrier
availability and shows recent data-route results. The metrics JSON includes
`wsmux_data` on the client and `wsmux_admission` on the server. The latter
counts queue timeouts and successful retries of slow opens. An idle carrier
count describes carriers without an open stream. It can differ from the number
ready to take a user at an exact instant. The authenticated address probe checks
the Upgrade; Connection Test sends a verified echo through the forwarded TCP
entry and reports whether TCP connected before an echo failed. For a first
reply breakdown, use the existing admission trace described above.

To drain selected incoming carriers during planned maintenance, set
`BP_WSSMUX_DRAIN_PEERS` in the WSS Mux server process environment to the absolute
path of a local operator-controlled file. List the established data-carrier
peer addresses, including their source ports, one per line, as observed by the
server. The WSS Mux debug log lists these peers when this setting is enabled.
Write replacements atomically. The scheduler excludes marked carriers from new
admissions and preserves existing streams. If every ready carrier is marked,
requests remain pending until an eligible carrier becomes ready or their
pairing deadline expires. Clear the file to resume normal scheduling.
This setting is optional and changes only stream admission.

The opt-in `TestWSSMuxDedicatedLivePath` fixture supports
`BP_WSSMUX_LIVE_COMPARE=1`. It verifies 40 fresh TCP echoes while a single
existing stream transfers verified data with a capped offered load. Compare
matched baseline and candidate runs on the same two hosts. Report failure
counts, p50/p95/p99 for fresh echoes, and one-direction application echo
goodput. The live fixture uses dedicated ports and does not reconfigure the
network or the running service.

Last verified against Backpack v1.27.1 (2026-11-24)

<div dir="rtl">

**خلاصهٔ فارسی**

دو سمت جدید، داده را داخل فریم معتبر WebSocket می‌فرستند؛ سمت قدیمی فقط با
قالب قدیمی خودش سازگار می‌ماند. ابتدا سرور را ارتقا دهید: کلاینت جدید از اولین
اتصال اثبات هویت سرور می‌خواهد. در simple_auth، گواهی و نام سرور پیش از ارسال
توکن بررسی می‌شود و برای گواهی خصوصی باید wss_ca_file را در کلاینت تعیین کنید.
پروفایل نمونه برای هدف ۶۰۰ مگابیت، نسخه mux برابر ۲، پنجره هر جریان ۱۶ مگابایت،
هشت اتصال گرم و سقف شانزده اتصال دارد؛ ظرفیت مسیر واقعی و مصرف حافظه باید
اندازه‌گیری شوند. این تغییرات تضمین شناسایی‌نشدن نیستند. بارگذاری آزمایشی و تغییر
MTU یا صف شبکه را روی سرویس دارای کاربر اجرا نکنید.

</div>

## Diagnosing data admission and capacity

Set BP_WSSMUX_CONFIRM_ADMISSION=1 on a WSSMux client to try the negotiated
carrier confirmation. An upgraded server sends it before the client marks the
carrier ready. Keep this experiment disabled for the default deployment until
its tail latency improves. Legacy peers keep their original wire format.
The client counts a data upgrade as an admission-limit response when BackPack
marks its HTTP 503 response. A plain 503 from an endpoint or proxy counts as
a route failure. The diagnostic view shows the last failure and the active
retry window. Set the server ceiling at or above the required client floor.

The authenticated /probe measures the upgrade route. Use a verified forwarded
backend reply to verify that the data path can actually serve traffic. On
multi-endpoint clients, the initial dial budget can grow for an endpoint with
observed slow handshakes. The round reserves time for alternative endpoints,
and a cooling pool allows at most one early recovery probe at a time.

For a dedicated interactive listener, optionally set the server process
environment variable BP_WSSMUX_INTERACTIVE_PORT to its local listening port.
One physical carrier is preferred for that listener when healthy. Ordinary
listeners use a healthy ordinary carrier first and can borrow the reserved one
when no healthy ordinary carrier is ready. The two request classes share the
queue limit. Bulk leaves space for one interactive request when the queue has
at least two slots, and a waiting bulk request gets a turn after at most three
interactive admissions. Leave the variable unset for the default FIFO scheduler. Compare fresh p95/p99 and sustained verified goodput on your path.

## Experimental stream resume sidecar

Build the optional sidecar with go build ./tools/wssresume-pilot. Its edge and
exit roles wrap a dedicated TCP forwarding rule over WSSMux. Run the edge on
the server host with a loopback listener and set its target to the WSSMux entry.
Set that forwarding rule's destination to the exit's loopback listener on the
client host, and set the exit target to the backend's loopback address. Both
roles accept -listen, -target, and -key-file. Use a separate shared key file
with at least 32 bytes. The authenticated replay connection has a bounded
resume window of seven seconds after carrier loss, a 2 MiB replay window per
stream direction and a shared 128 MiB budget for live replay blocks per sidecar
process. Each role admits up to 2,048 sessions. The exit limits pending
carrier handshakes separately so that a full session table can still accept
replacements for live streams. These bounds exclude kernel
socket buffers and other process allocations. Restarting a sidecar ends its
in-memory sessions. Existing unwrapped WSSMux ports continue using the standard
stream protocol.

A WSSMux UDP forward shares the ordered TCP connection and can pause during
TCP retransmission. For a latency-sensitive UDP service, the existing reverse
UDP transport can run as a separate tunnel with its own bind address and UDP
mapping, while TCP ports continue over WSSMux. The endpoints must support UDP
on that path. Measure datagram loss and p95 separately from the TCP
throughput measurement.
