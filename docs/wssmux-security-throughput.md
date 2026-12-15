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

The WSSMux v2 sender can drain up to 16 already queued frames in one burst.
It does not wait to fill the batch. Short data can move ahead of bulk data
from other streams while preserving byte order within each stream.
See [WSSMux resources](wssmux-resources.md) for TLS write buffering.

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
origin, set `wss_ca_file` on the client to its trusted PEM CA/certificate. A
missing or unreadable bundle can be loaded on a subsequent connection attempt.
After a successful load, reload the client to pick up changes to the trust bundle.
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

## Stream scheduling on a shared carrier

smux sends queued data frames in round-robin order across ready streams.
On Linux, reverse WSSMux uses adaptive send-queue tuning for new data
carriers by default. Each peer tunes its own send direction. Set
`BP_WSSMUX_LIMIT_TCP_BACKLOG=0` in a peer's process environment before
starting it to use the system TCP queue setting for that peer.

The tuner observes the socket during writes. It applies a 256 KiB
`TCP_NOTSENT_LOWAT` threshold when the receiver window persistently limits
a slow transfer and the unsent queue is already large. Even with a wide
receive window, a slow link can build up unsent data. When at least 64 KiB
is waiting and the estimated queue delay reaches 100 ms, the tuner can use
a 64 KiB threshold. It restores the original setting when neither limit
applies. Other platforms use their system TCP settings.

The queue threshold gives smux more opportunities to interleave ready
short streams with bulk traffic. An in-progress frame or TCP
retransmission can still delay streams on a shared connection.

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

Each WSSMux control round shares one `dial_timeout` across TCP and TLS setup,
HTTP Upgrade, authentication, and retry delays. A single endpoint shortens its
retry delay when needed to leave time for another attempt. With multiple
endpoints, failover reserves time for later candidates.

For a server-side physical session limit, set `wssmux_max_sessions` in
`[server]`. It includes pending data upgrades and established physical
sessions. Zero leaves the limit disabled. Allow at least the client's warm
pool and leave headroom for growth or make-before-break draining. The
Throughput profile warms 64 sessions, so a server ceiling of 64 leaves no
headroom. `mux_con` still controls the stream limit on each carrier.

WSSMux can override the TCP edge address and TLS/HTTP name separately for
each configured endpoint. Use the hostname or IP and port from `remote_addr`
or `fallback_addrs`. Hostname case, surrounding whitespace and equivalent IP
spellings are normalized when matching an override. Conflicting entries for
the same endpoint are rejected. An omitted field inherits the client setting.
The override applies to control, data and authenticated health probes.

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

### WSSMux admission under contention

Set `BP_WSSMUX_TRACE_STAGES=0` to keep first-reply trace records while
omitting stage events and queue snapshots from a performance comparison.
The duplex stress workflow uses the full trace.

The balanced queue takes an ordered snapshot of ready carrier pointers under
the mutex. It ranks the snapshot outside the mutex and revalidates the
selection before handing the request to its carrier. Admission retains the
TCP pressure, bidirectional bulk activity, interactive preference, and
readiness ordering.

The duplex stress workflow benchmarks concurrent admissions against the PR
base. It reports queue and mutex wait p99, lock-hold p99, CPU, and TCP_INFO
calls across 8, 32, 64 and 128 carriers. It measures an idle pool and a pool
where recent bulk activity keeps every carrier in the ranking pass.
For a manual replay, dispatch `wssmux-duplex-stress.yml` at the candidate ref
and pass the prior baseline SHA as `baseline_ref`. The Actions summary links
the revisions to each stress case and its logs include the smoke and sustained
results plus the late-MTU diagnostic control.

The independent duplex stress test keeps 128 WSSMux carriers open for
30 minutes per case. It keeps eight verified bulk streams active in both
directions, presents 40/120 ms target RTT concurrently, and runs four
consecutive churn phases with 8, 16, 32 and 64 workers. The workflow pairs
GOMAXPROCS 1, 2, 4 and 8 with 0% and 0.1% packet loss. It cuts one non-bulk
carrier while traffic is active and records replacement carriers. It allows
one interrupted churn probe during the cut phase and fails on other probe
errors or any echo mismatch. Each
case reports process CPU, CPU per GiB of verified payload, admission and
sampled queue-lock percentiles, peak RSS/heap/goroutines/FDs, GC pauses,
payload throughput and verified goodput by direction. CPU includes the
two endpoints and the test harness. The fixture enables diagnostic tracing
and lock sampling in these builds.

The WAN fixture matches both TCP ports before redirecting an impaired carrier
to netem. Local application sockets can share a carrier's numeric source
port on a different connection. The fixture smoke test verifies that those
sockets bypass the impaired qdisc.

### Experimental WSSMux RTT preference

Set `BP_WSSMUX_RTT_PREFERENCE=1` on a Linux WSSMux server to try RTT-aware
admission. The default uses the congestion and readiness scheduler described
above. The experiment prefers a ready sibling in the same carrier class
when its cached RTT is at least 25 ms and 25% below the normal choice and
its send pressure is no higher. One active bulk relay may share the
faster carrier. Above that, the faster carrier must carry no more bulk
relays than the normal choice. If the scheduler finds a carrier without
recent bulk traffic for an interactive request, RTT ranks only other
carriers without recent bulk traffic. A recent TCP retransmission suspends
use of that carrier's RTT while it recovers.

The asymmetric workflow uses identical traffic on main and the candidate,
with RTT disabled and enabled on the same candidate binary. It verifies
payload integrity and checks paired p99, CPU/GiB and goodput under healthy
and asymmetric conditions. It resolves both revisions once for the full
seed matrix. In both asymmetric WAN cases, the candidate with RTT preference
disabled must stay within 10% of baseline p99 independently of the RTT
experiment. To replay a comparison, dispatch
`wssmux-asymmetric-bench.yml` at the candidate ref with the recorded
`baseline_ref` SHA.

## Recovery, live diagnostics and planned drain

With two or more configured addresses, a WSS Mux data-dial round shares the
configured `dial_timeout`. It tries up to three routes with an initial quick
budget of up to 800 ms, adjusted for observed handshake times. When multiple
routes time out and two upgrade slots are available, the client gives one
continuation to the first timed-out route and uses the other slot to continue
the other timed-out routes. With one available slot, the first timed-out
route can use the full remaining budget. A short round can start a backup
while the preferred dial is still pending when both upgrade slots are
available. The backup slot advances through eligible routes within the round
deadline while the preferred dial keeps its own timeout. With one available
slot, the attempts share the remaining time sequentially. The first
successful upgrade wins and any competing attempt is canceled.
The control address stays in place. At most 16 WSS Mux upgrades are in flight
at a time, including requests from pool repair and the control channel.
A failed data route waits for a jittered exponential cooldown (up to 30
seconds), then allows one recovery probe at a time. This applies to single
addresses as well as fallbacks. A quick timeout and its continuation count
as one failure for backoff. An explicit admission-limit response uses its
own short cooldown. Other available routes can continue to serve the pool.
Established carriers use smux keepalives to detect a silent peer. The client
reconciles lost capacity with the current pool target. As replacement carriers
become ready, the client can use the freed upgrade slots to restore the
configured warm pool before the next sizing tick. A new loss stops that refill.

The WSS Mux client increases that target after three consecutive one-second
samples with all installed carriers in use and CPU headroom. It looks for
TCP send pressure on the client (including RTT inflation when sends are queued)
or for high throughput with sustained server demand. Where TCP information
is unavailable, throughput supplies the load signal. The 85% CPU threshold is
relative to the process's Go scheduler capacity. Explicit server requests can
still open carriers for queued users within the configured session and
in-flight upgrade limits.
During a short cooldown, the client can coalesce a burst of server requests
into one dial when a route becomes eligible within the pairing window.
An interrupted connection during upgrade, including while reading a negotiated
admission confirmation, or an HTTP 503 without a capacity-limit indication can
give a pending request one recovery round within that window, subject to route
cooldown and upgrade limits.

Updated peers negotiate per-carrier idle retirement. After a peak, an unused
carrier can retire even while a different carrier still carries a long-lived
stream. The negotiated pool floor, open streams and queued users are preserved.
With a peer that does not acknowledge this behavior, retirement follows the
previous whole-tunnel activity rule.

Health distinguishes the authenticated control channel from data carrier
availability and shows recent data-route results. When WSSMux is active,
Health uses the engine's pool counters even if WSSMux is a fallback transport
or the control channel uses a backup port. The metrics JSON includes
`wsmux_data` on the client and `wsmux_admission` on the server. The latter
counts queue timeouts and successful retries of slow opens. Its `queue`
object and the Health admission queue report waiting connections, interactive
waiters, the queue limit, unassigned ready carriers and capacity rejections.
Queue rejections count offers refused by the forwarded-connection queue,
independently of rejected physical carrier upgrades. An idle carrier
count describes carriers without an open stream. It can differ from the number
ready to take a user at an exact instant. The authenticated address probe checks
the Upgrade; Connection Test sends a verified echo through the forwarded TCP
entry and reports whether TCP connected before an echo failed. For a first
reply breakdown, use the existing admission trace described above.

New WSS Mux streams prefer ready carriers with lower send pressure. Linux
uses two fresh samples with marked loss or outstanding retransmissions in
TCP fast recovery to apply a small minimum pressure score. The kernel's
retransmission-timeout retry count feeds the existing stall detector.
When at least 32 KiB is waiting in the Linux send queue, WSS Mux uses
pressure buckets of at most 10 ms so moderate queue delay can steer new
streams away from busy carriers on a high-RTT path.
The scheduler also applies a bounded penalty for recent bulk in either
direction, since the local kernel can only report its own send queue.
Each direction can reach the bulk threshold across multiple small frames
within 100 ms.
With otherwise equal scores, it prefers lower send pressure, then less
recent bulk activity and fewer active bulk streams. If framed WSSMux carriers
still tie with at least one active bulk stream each, the one with fewer
occupied stream slots wins. A relay counts as one bulk stream after carrying
256 KiB within a one-second sample in either direction. Smaller bursts can
renew that classification. It normally expires after one second without a
qualifying sample, but a blocked write can keep it active until the write
finishes or the relay ends.
A carrier with available slots can still serve
users when its peers are full or unavailable. Each established stream stays
on its original data carrier, and the control connection has its own TCP
socket. Loss can still block delivery within an affected TCP connection.

To drain selected incoming carriers during planned maintenance, set
`BP_WSSMUX_DRAIN_PEERS` in the WSS Mux server process environment to the absolute
path of a local operator-controlled file. List the established data-carrier
peer addresses, including their source ports, one per line, as observed by the
server. The WSS Mux debug log lists these peers when this setting is enabled.
Write replacements atomically. The scheduler excludes marked carriers from new
admissions and preserves existing streams. A draining carrier still occupies
its physical session slot. When queued users need more capacity and the server
has room for another session, it asks the peer to open one within the pairing
deadline. The client's session ceiling and route retry limits still apply.
Clear the file to resume normal scheduling.

The opt-in `TestWSSMuxDedicatedLivePath` fixture supports
`BP_WSSMUX_LIVE_COMPARE=1`. It verifies 40 fresh TCP echoes while a single
existing stream transfers verified data with a capped offered load. Compare
matched baseline and candidate runs on the same two hosts. Report failure
counts, p50/p95/p99 for fresh echoes, and one-direction application echo
goodput. The live fixture uses dedicated ports and does not reconfigure the
network or the running service.

Last verified against Backpack v1.30.0 (2026-12-15)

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
The client treats a marked BackPack HTTP 503 response as an admission limit.
When the ready queue fills after upgrade, negotiated confirmation reports the
same admission limit with a WebSocket close code. A plain 503 from an endpoint
or proxy counts as a route failure. The diagnostic view shows the last failure
and the active retry window. Set the server ceiling at or above the required
client floor.

The authenticated /probe measures the upgrade route. Use a verified forwarded
backend reply to verify that the data path can actually serve traffic. On
multi-endpoint clients, the initial dial budget can grow for an endpoint with
observed slow handshakes. The round reserves time for alternative endpoints,
and each cooling route allows one recovery probe at a time after its retry
window expires.

For a dedicated interactive listener, optionally set the server process
environment variable BP_WSSMUX_INTERACTIVE_PORT to its local listening port.
One physical carrier is preferred for that listener while it has no measured
TCP send pressure or recent bulk activity, including on established streams.
When it is busy, the scheduler can use a quieter ordinary carrier.
Ordinary listeners use ordinary carriers even when they are congested. When
all ordinary carriers are full or opening streams, ordinary requests wait
within their pairing deadline and interactive requests can still use the
reserve. Ordinary listeners can borrow the reserve when it is the only
eligible carrier. A slow ordinary stream opening stays on its current carrier
while the only ready sibling is a reserve that it cannot borrow.
The two request classes share the local user queue. Each class leaves one slot
available to the other, including when one class fills the queue before the
other arrives. A configured queue size of one gets a second slot so each class
can wait. Bulk gets a turn after at most three
interactive admissions when a carrier can serve it. Leave the variable
unset for the default FIFO scheduler. Compare
fresh p95/p99 and sustained verified goodput on your path.

If the reserved carrier drains or leaves, the scheduler prefers an idle
carrier for the reservation. When all ready carriers are busy, one holds
the reservation and can pass it to an idle sibling. An idle sibling can also
take over after ordinary traffic borrows the only usable carrier. Open
relays stay on their original carrier.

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
