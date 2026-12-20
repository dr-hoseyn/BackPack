# WSS Mux resource use

## Adaptive TCP relay buffers

WSSMux starts each TCP relay direction with a pooled 2 KiB copy buffer. Full
reads can grow it to 16 KiB and then 64 KiB. Repeated small reads step it down.
A write taking 50 ms or more pauses growth for 250 ms. Raw TCP directions
and smux v1 streams relaying to TCP return to 2 KiB after about a second
without data. A smux v2 read can send a flow-control update under its read
deadline. On v2, the buffer returns to 2 KiB after the first short read
following an idle gap. A full read can resume bulk copying at the larger size.

The two directions share budgets with the other relay workers on their
physical session. Buffers above 2 KiB can occupy up to 2 MiB per physical
session and 32 MiB across WSSMux sessions in one process. Without growth
credit, streams continue copying with their current buffers. Near Go's
`GOMEMLIMIT`, active copies step down to 2 KiB and let the GC reclaim their
large buffers. Resizing happens after forwarding the current chunk, so
short reads, byte order and half-closes are preserved. Bulk reads into
WSSMux still observe the frame sizing described below.

The budget covers checked-out enlarged TCP copy buffers. The mandatory 2 KiB
buffers scale with open streams. Pooled free buffers are reusable by the
process and reclaimed by GC. Smux queues, TLS and socket memory are governed
separately. A failed write discards its copy buffer so it cannot be reused
while a pending smux send still references it. Smux allocates receive payload
storage as data arrives, under the
`mux_recievebuffer` session limit and the `mux_streambuffer` version 2 window.

## Ordinary framed WSSMux v2

The sender starts with 256 KiB of protocol credit. For windows at least
that large, the receiver skips the first window update for exchanges up
to 256 bytes, including the target address. At 257 bytes consumed, it can
expand if at least half the session budget is free. Under pressure it
keeps the initial window and checks again after another half window has
drained. Expanded windows stay open. No buffer is allocated by a grant.

The effective ceiling in bytes is
`min(mux_streambuffer, max(262144, mux_recievebuffer / 2))`.
Defaults remain 16 MiB per stream and 32 MiB per session. A smaller
configured stream window still goes out on the first read. A peer can
already send 256 KiB before that update. Allow space for initial grants
and one incoming frame. These limits count payload bytes. Several
stalled streams can together exhaust a session and block later frames
on its ordered TCP connection.

Newly active streams join behind the pending round. Each stream keeps
its own control and data ordering. A short data frame can still take
one early turn before a large frame. These changes apply independently
on each endpoint with no wire negotiation or new settings. Legacy raw,
v1, plain WebSocket, explicit batch and LAN paths retain their policies.

## Short-connection announcements

The reverse WSSMux server follows each smux stream-open header with its target
address before relaying application data. For negotiated binary WebSockets it
copies at most one eight-byte open header and sends it with the next mux write.
The usual open/address pair therefore shares one WebSocket message and one TLS
record instead of two. Interleaved controls or another open flush the previous
header in order. No timer, application payload queue or per-session bulk buffer
is introduced. Failed writes remain terminal, including later open attempts.

This carrier is deliberately restricted to reverse WSSMux server admission.
Generic smux users may wait for AcceptStream before writing, so their opens
remain immediate. Legacy raw peers and the reverse client use their previous
carriers. Both mux protocol versions keep exactly the same ordered bytes;
peers already supporting binary framing require no new negotiation extension.

`TestWSMuxConnectionChurnProfile` is an opt-in byte-verified loopback workload
with 16 workers opening 4,096 real WSSMux connections. Recovery CI copies the
same fixture to the baseline and alternates five independent processes,
checking CPU per connection, completed connections per second and p99 latency.
`BenchmarkWSMuxStreamAnnouncement` separately measures the two metadata writes
over real TLS; its reduction in records or time is not a whole-tunnel CPU or
WAN throughput claim.

## CPU cost at TLS record boundaries

WSS relay reads and WSSMux's send-side frame ceiling leave room for WebSocket
and mux headers near common 16 KiB TLS record boundaries. A 32768-byte WSSMux
payload becomes at most 32752 bytes, and a configured 65535-byte payload becomes
at most 65520 bytes. An ordinary WSS relay reads at most 16376 or 65528 bytes
into its existing 16/64 KiB buffer. The full read still grows the adaptive
buffer. Plain WS and custom frame sizes already clear of a record boundary
retain their existing sizes. These are send-side ceilings; stored configuration,
receive windows, encryption and application byte order stay unchanged.

Large TCP reads into WSSMux are capped at a whole number of its effective
frames (for example 65504 bytes for two 32752-byte payloads), avoiding a tiny
third mux frame after each 64 KiB read. This policy applies only in the
direction writing into WSSMux. It does not gather data, delay short reads,
wrap connections or alter directional close, cancellation or pacing behavior.

This avoids creating a tiny extra TLS record solely for headers. A controlled
real-TLS test on both client/server writers with fixed record sizing verifies
3 to 2 records for a 32 KiB mux payload, 6 to 4 at the maximum mux payload, and
5 to 4 for a 64 KiB ordinary WSS payload. Production keeps its existing TLS
record policy, including smaller records early in a connection. Small messages
do not wait for a batching timer. On direct TCP, the WSSMux v2 writer can
hold one full encrypted record for a paired write. It flushes any remainder
before reporting success and can release the drained buffer on an isolated
heartbeat. This changes socket writes while preserving TLS framing. Record counts
alone do not establish a reduction in whole-process CPU or WAN latency.

Recovery CI compares WSS and WSSMux against the PR base in five alternating,
independent client/server processes. It measures process CPU seconds per GiB
of verified data alongside goodput and fresh-user p99, with 64 idle users and
eight bulk workers. Artifacts `wss-cpu-quality` and `wssmux-cpu-quality` contain
the raw samples, exact commits, comparison and CPU profiles. These workloads
measure a combined loopback process, not an isolated production server.

Other buffered TCP relay directions start with a pooled 16 KiB buffer. A full
read grows that direction immediately to the pooled 64 KiB bulk buffer. No bytes are
held back to gather a larger write, and no application deadline changes.
Directions that never fill the small buffer retain one quarter of the previous
copy-buffer memory. This is a buffer-size calculation, not a claim that process
RSS falls by 75 percent: mux queues, TLS, stacks, sockets and other state remain.
Buffers held by a failed mux write are never recycled into another transfer.
The TCP relay also reuses its caller for one direction instead of keeping a
third goroutine parked beside two copies. The existing cancellation callback
interrupts idle reads, and both directions are joined before releasing quotas.

## Failed data sessions

When a mux data session fails, its users are released so fresh connections
can progress without a tunnel restart. Silent control peers are recovered
after 30 seconds without inbound control traffic. These fixes preserve the
existing pool settings, framing and authentication.

## Physical session growth and retirement

WS Mux and WSS Mux sample session occupancy once per second. WS Mux grows
its pool based on connection requests and throughput. WSS Mux raises its
repair target after three consecutive samples with all tracked carriers in
use, CPU headroom, and sustained TCP send pressure or sufficient throughput
and demand. See [WSS Mux recovery](wssmux-security-throughput.md#recovery-live-diagnostics-and-planned-drain)
for the sizing and cooldown rules.

With negotiated per-carrier WSS Mux retirement, the client can lower its
repair target after 30 seconds with spare sessions and no new session demand.
The server can retire a carrier after 60 seconds without streams or relay
workers when the admission queue is empty, including while another carrier
is busy. The earlier retirement extension also requires a 30-second
observation of quiet tunnel-wide traffic. Both paths retain the negotiated
floor and leave sessions with open streams in service.

## Version agreement and older peers

The authenticated HTTP upgrade on a WS Mux/WSS Mux **data connection** now
offers supported smux versions. Two automatic peers retain version 1. An
explicit version 2 on either new peer negotiates version 2, which enforces the
configured per-stream flow-control window. Explicit version 1 is honored;
incompatible explicit choices are rejected during setup. Existing presets
already pin version 2. A blanket automatic upgrade was rejected after the
lossy-path comparison showed worse fresh-user tail latency.
The control-channel framing and session-bound credential stay unchanged.
New data peers now negotiate RFC 6455 binary framing, and reverse clients
require server authentication on their first connection. See
[WSS authentication and capacity](wssmux-security-throughput.md) for the server-first
upgrade order, certificate trust behind TLS terminators, and a bounded 600 Mbit/s
profile.

An older peer sends no negotiation headers. That connection retains the legacy
static choice: auto uses version 1; an explicit version uses that number. Both
ends of an explicitly pinned legacy connection must still match. Idle
retirement is enabled only when the pool-floor extension is acknowledged, so
an older client is not asked to understand retirement. Upgrade peers in either
order; upgrading both enables the new session behavior.

Version 2 makes `mux_streambuffer` effective. A hand-written small stream window
can cap throughput on a high-RTT route. For ordinary framed WSSMux v2, check
the effective ceiling above when sizing both windows for the required
per-stream rate and round-trip time. Leave `so_pin_tcp = false` unless
measurements justify fixed TCP buffers. When enabled, positive `so_rcvbuf` and
`so_sndbuf` values apply to the client's data connections and to connections
accepted on the server's WSSMux port. Zero leaves the corresponding buffer to
the kernel. Size these options independently on each host.

## Measure before tuning the garbage collector

Compare at the same offered load, CPU allocation, runtime settings and helper
configuration. Record idle, peak and post-peak heap and RSS, socket memory,
CPU-seconds per application GiB, fresh-user p99 latency and failed transfers.
Do not interpret lower CPU caused by lower delivered throughput as an
improvement. Loopback measurements establish regressions, not WAN capacity.

The `WSS Mux resource verification` workflow alternates five independent
baseline (`v1.16.0`) and candidate processes on one runner. Each holds 1,000
verified idle TCP streams while eight workers transfer random payloads and
new users send probes. Both revisions use smux 2, as existing presets do, to
isolate resource policy from protocol changes. Every echo is checked byte-for-byte. CPU covers the
combined client/server process; echo goodput counts one direction's application
bytes once. The report includes GC cycles and pause time. A separate real
60-second retirement test keeps one user silent, verifies the pool returns to
its configured floor and then transfers more bytes on that same connection.
The broader throughput workflow independently verifies one-direction capacity.
An additional comparison uses disposable network namespaces with 40 ms delay
in each direction, 0.1 percent packet loss and a 200 Mbit/s queue, applied only
to the actual tunnel port at receiver ingress through IFB. The isolated
interfaces use MTU 1500 with TSO/GSO/GRO disabled and a fixed loss seed. This
avoids the TCP Small Queues and giant-loopback-packet artifacts described in
the [tc-netem manual](https://www.man7.org/linux/man-pages/man8/netem.8.html).
It keeps the application/backend hops local and
compares three independent processes per version with 16 idle streams in each
of two modes: automatic version selection and explicitly pinned smux 2.

Reproduce on Linux:

```sh
GOMAXPROCS=4 BP_RESOURCE_BENCHMARK=1 \
  go test ./internal/e2e -run '^TestWSMuxResourceProfile$' -count=1 -v
BP_RESOURCE_RETIREMENT=1 \
  go test ./internal/e2e -run '^TestWSMuxPoolRetiresAfterLoadWithoutDisconnectingQuietUser$' -count=1 -v -timeout 3m
```

For a production workload, temporarily set `pprof = true` and capture a CPU
profile and heap during representative traffic. Server pprof is on
`127.0.0.1:6060`, client pprof on `127.0.0.1:6061`; use SSH forwarding to reach
them. Keep these endpoints on loopback. Separate GC work from TLS/crypto,
syscalls, allocation and scheduler work before choosing a tuning change.

No `GOGC` or `GOMEMLIMIT` override is enabled by this release. `GOMEMLIMIT` is a
soft budget for one Go runtime, not a hard RSS limit or a limit on all tunnel
processes. Leave room for kernel socket memory, helpers and peak live data.
Lowering the limit below live demand increases collection work; lowering GOGC
also trades CPU for RAM. Preserve runtime defaults unless a same-load profile
and a p99/throughput comparison justify a per-service setting.

## Bounding a half-closed relay

When one direction of a forwarded TCP stream finishes, the relay propagates the
close to the far side and keeps the other direction open for the reply — correct
TCP half-close behaviour. If that far peer then vanishes without a FIN (a user
whose connection dropped uncleanly, or a backend that stops draining), the
surviving direction can block in `Read` — or in a `Write` the peer never drains —
for the life of the tunnel. The socket and whatever the kernel has buffered for
it stay resident until the whole tunnel restarts. Under load this shows up as a
growing pile of `FIN_WAIT2`/half-open sockets on the kharej side and steadily
rising TCP memory, relieved only by the periodic restart.

`half_close_timeout` (seconds) starts the idle window when either direction
reaches EOF, including while its FIN is waiting to be sent. Each outgoing
smux data frame or completed write to the local TCP socket resets the window.
Local TCP writes use smaller chunks when the timeout
is enabled so a slow receiver can make progress without draining a full
relay buffer at once. If the idle window elapses, both ends are closed. It is
off by default (`0`), preserving the previous wait-forever behaviour, and
applies to the WS Mux / WSS Mux relay path. Set it a little above the longest legitimate
idle gap you expect on a half-open stream (for example `90`, matching the
default keepalive period) on deployments that see the half-open pile-up.

## خلاصهٔ فارسی

<div dir="rtl">

بافر هر جهت رلهٔ TCP در WSSMux از ۲ کیبی‌بایت شروع می‌شود و برای انتقال
حجیم می‌تواند به ۱۶ و سپس ۶۴ کیبی‌بایت برسد. کاهش مصرف کل حافظه به بار،
TLS و بافرهای سوکت بستگی دارد.

در WS Mux و WSS Mux، نشست‌های اضافی فقط وقتی هیچ استریم یا کاربر باز ندارند و
۶۰ ثانیه بیکار بوده‌اند بسته می‌شوند. حداقل پول حفظ می‌شود و کاربر ساکت قطع
نمی‌شود. هر دو سمت جدید، نسخهٔ smux را هنگام handshake هماهنگ می‌کنند؛ ارتباط
با نسخهٔ قدیمی از انتخاب قبلی استفاده می‌کند. برای فعال‌شدن بازنشستگی امن، هر
دو سمت را ارتقا بده. اندازهٔ پنجره‌ها و تنظیم GC را بدون سنجش سرعت و تأخیر کم
نکن؛ تست این صفحه مصرف CPU و حافظه را همراه با صحت داده و تأخیر کاربران جدید
مقایسه می‌کند.

</div>

Last verified against Backpack v1.31.0 (2026-12-20)

## Default Linux engine

Linux amd64 and arm64 Makefile builds embed the Rust WSSMux worker. See [selection, limits and Go rollback](../experimental/wssmux/README.md) before comparing resource use. The Go diagnostic overlay continues to target the Go path.
