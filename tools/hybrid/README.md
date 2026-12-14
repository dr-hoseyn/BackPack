# Experimental WSSMux over Linux MPTCP

The switch changes only the direct tunnel sockets. Production defaults, the
legacy optional TCP fallback, and the separate `mptcpmux` engine are unchanged.
Set the same keys in the existing server and client TOML tables.

| Mode | transport | mptcp | mptcp_required |
|---|---|---|---|
| A. WSSMux | "wssmux" | false | false |
| B. Independent native connections | "tcp" | true | true |
| C. Shared WebSocket carriers | "wssmux-mptcp" | omit | omit |
| D. MPTCP TLS Mux | "mptcpmux" | omit | omit |

Mode D uses the existing strict TLS 1.3 and smux v2 transport. Follow the
[separate TLS and identity settings](../../docs/mptcp.md#experimental-strict-reverse-transport).
The benchmark uses that engine's TLS wrapper and secure mux settings on a shared
MPTCP socket, without WebSocket encapsulation.

Mode B uses the native reverse TCP protocol with no application multiplexing
and no TLS. Use it only where that protection model is appropriate.
To migrate an earlier Hybrid configuration, change the transport on both peers and remove the two MPTCP booleans. Ordinary `wssmux` stays on TCP.

Mode C keeps the existing WSS credentials and TLS settings. An example change
to both sides of an existing working WSSMux pair follows.

```toml
transport = "wssmux-mptcp"
mux_version = 2
```

Set `connection_pool` and `wsmux_max_sessions` on the client and
`wssmux_max_sessions` on the server to bound the number of physical carriers.
Budget connection admission separately from stream windows. Use
`max_connections` on the server to bound forwarded connections. Keep enough
carrier capacity for the desired `mux_con` and allow space for growth.
Strict mode requires native Linux, no proxy, managed helper or transport
rotation. Provision direct peer addresses. A TLS-terminating intermediary
breaks end-to-end socket continuity.

Both peers request MPTCP and check the negotiated protocol, peer key, fallback
flag and established subflows before accepting the socket for tunnel use.
The listener stays open for MP_JOIN. Set `mptcp_min_subflows = 2` on both sides
to require two established paths before admitting a tunnel. Values 2–32
wait up to five seconds, bounded by the connection or request context.
One explicitly permits delayed additional paths. Omission or zero
preserves the original single-path admission policy. This counts the
initial subflow and checks admission only. A surviving path can carry
traffic after withdrawal. This setting applies to `wssmux-mptcp` and direct TCP with `mptcp_required`. It cannot verify physical diversity. The application adds
no per-stream socket, polling goroutine, buffer or write queue in C.
Checks are at admission. Use `ss -Mnti`, `ss -nti`, and path counters for
ongoing observations. See [the existing deployment notes](../../docs/mptcp.md)
for endpoint provisioning. The app does not set routes or kernel parameters.
A lost subflow can be recovered inside Linux. A completely lost carrier
terminates its streams. New streams can use a replacement carrier. No replay.

On strict WSSMux the server samples MPTCP subflows during carrier selection
at most once per 50 ms per candidate. It combines existing socket pressure
with active subflow loss, timeout retries, and delay spread. After a drop
from multiple paths to one, a carrier yields to a healthy sibling for up to
five seconds. A sole available carrier remains usable. A slow idle backup
does not by itself cost a penalty. A failed sample uses ordinary socket
pressure and clears the RTT estimate. Negotiation still fails closed.
The existing optional BP_WSSMUX_RTT_PREFERENCE=1 setting uses the slowest
active subflow RTT or the fastest known RTT while all paths are idle.
This policy only affects new streams. Linux selects subflows for packets.

## Loss and pause measurements in a disposable guest

The [eight-carrier template](hybrid-loss8.toml) sets the pool and session
limits for a single-interface experiment. The fixture distributes 16 streams
statically. The template is a separate configuration example and does not
set kernel timers or guarantee even placement in a live pool.

[loss_lab.sh](loss_lab.sh) runs three rotations of the four transports.
Use a disposable Linux guest with eight vCPUs, no external adapter, root,
iproute2 with netem seeds, the 200 ms default TCP RTO floor and MPTCP.
The script requires an outer network namespace containing only loopback,
creates two inner namespaces and adjusts only their veth routes. Do not
apply the short RTT route settings to the host. The address and delay in
this fixture are specific to its test network.

Build the Linux network test executable in the repository. Inside the
guest, with the binary and script in the working directory, run

```sh
ip netns add outer
HY_ISOLATED=1 HY_BIN="$PWD/net.test" ip netns exec outer sh ./loss_lab.sh >loss.log 2>&1
ip netns del outer
```

On the analysis machine run `python tools/hybrid/loss_report.py out loss.log`.
Keep the source log even when a test fails. The analyzer records every
attempt and withholds medians below three successful measurements. Data
loss starts after the verified warmup. The previous cold-start screen
remains separate. The 93 ms download control leaves route timers at the
kernel default. See [the report](BENCHMARK_REPORT.md) for the controls,
limitations and measured stall rates.

## Reproduce the delivery audit

Use an isolated, disposable Linux guest with eight vCPUs, MPTCP, veth,
iproute2, netem and Go. Build the original binary from a fresh release
archive. The adapter installs only test files there. Run from the repository
root with an empty temporary directory for the baseline.

```sh
set -eu
d=$(mktemp -d)
mkdir "$d/base"
git archive f7c84a5ff9a8e9c62b43c1d452b018bd27728276 | tar xf - -C "$d/base"
python3 tools/hybrid/audit_baseline.py "$d/base"
(cd "$d/base" && CGO_ENABLED=0 go test -c -ldflags="-s -w" -o "$d/base.test" ./internal/utils/network)
CGO_ENABLED=0 go test -c -ldflags="-s -w" -o "$d/net.test" ./internal/utils/network
cp tools/hybrid/{controlled_lab,transport_audit}.sh "$d/"
cd "$d"
export HY_BIN="$d/net.test" HY_BASE="$d/base.test" HY_ISOLATED=1
for profile in clean mild medium severe hold10 hold25 dual echo tail regress returncut wancontrol wanlab
do
  status=0
  HY_PROFILES="$profile" unshare -mn sh ./controlled_lab.sh audit >"$profile.log" 2>&1 || status=$?
  printf '%s exit %s\n' "$profile" "$status"
done
```

The guest must allow namespace creation and mounts. Run with guest root
privileges. Use Bash for the commands above. Keep the logs even on failure.
Each process has a 220 s test deadline and 230 s external kill limit or
less. The digest transaction deadline is 10 s. A nonzero exit is expected
if a transaction fails. Use the data branch's `analyze.py` next to the
logs named `lab13*.log` for the first audit or `lab14*.log` for the
congestion follow-up. For the pacing experiment use the new analyzer with
logs named `lab15*.log`. The console logs include individual measurements
and failure stages. The `original` arm requires the archived release binary.
`hybrid-tcp` exists only in the test fixture. It runs the optimized paths
without requesting MPTCP. The strict arm requires successful MPTCP inspection.
The experiment fixes the carrier count at one and disables automatic sender
selection so both optimized arms use identical flags.

## Matched congestion control and digest verification

Use [controlled_lab.sh](controlled_lab.sh) only inside a disposable Linux
guest with an isolated mount namespace and no external network. Build
the Linux amd64 network test executable from the repository root with
`GOOS=linux CGO_ENABLED=0 go test -c -o net.test ./internal/utils/network`.
The guest needs root, eight virtual CPUs, MPTCP, veth, netem and iproute2.
For each profile use a fresh mount and network namespace inside the guest.

```sh
export HY_ISOLATED=1 HY_BIN="$PWD/net.test"
for profile in loss paced download upload digest paths
do
  unshare -mn sh tools/hybrid/controlled_lab.sh "$profile" >"$profile.log" 2>&1 || echo "$profile failed"
done
```

The runner uses CUBIC in both namespaces. With `HY_CHECK_CUBIC=1` the test
process also checks the actual algorithm on every accepted and dialed socket.
Keep the BEGIN/END lines and stderr, including unsuccessful samples.
The `hybrid-old` control enables strict MPTCP on an otherwise ordinary WSSMux
carrier. The 256 KiB Hybrid arm changes only the maximum stream window.
The paths profile compares one versus two virtual paths, with 60 Mbps of
capacity per path. Inspect both initial and final subflow counters.
The digest test sends one block on a fresh stream and checks the SHA-256
response at the original sender. This guest cannot establish a conclusion
about independent physical paths or the previous WAN failures.

The [historical measurements](https://github.com/dr-hoseyn/BackPack/tree/115d6460f88ddf7217f0577521c4523a1d214839/tools/hybrid)
are pinned outside the current source tree. To verify the original JSON
exports without downloading them individually, use a checkout containing
that commit and run the following from the repository root.

```sh
dest=$(mktemp -d)
git archive 115d6460f88ddf7217f0577521c4523a1d214839 tools/hybrid | tar -x -C "$dest"
manifest="$PWD/tools/hybrid/results.sha256"
(cd "$dest/tools/hybrid" && sha256sum -c "$manifest")
```

## Comparing congestion policies

The audit defaults to CUBIC at both endpoints. To run matched BBR instead,
make BBR available inside the disposable guest and export `HY_AUDIT_CC=bbr`
before the profile loop. Both socket algorithms are checked after connection.
Add `full93` to include all sizes and duplex at 93 ms RTT and 5% loss.
The shorter `wanlab` isolates the historical one-way 64 KiB and 1 MiB cases.
With BBR available, add `policy` to the loop to run paired strict Hybrid
trials at 93 ms nominal RTT with 5% loss. This profile fixes the server
algorithm at BBR and uses the actual automatic dial policy on the client.
It compares the default client with an explicit BBR request, using identical
sender settings, payloads and transaction deadlines in each pair.

The JSON events report first and last payload progress, payload Write
return, completed digest Write and full digest read in microseconds from
the common transaction start. A zero timestamp means the event was absent.
A digest read deadline can coincide with an incomplete payload. Check
`Received`, `AckWritten`, `WriteError` and `ReadError` before diagnosing
a lost ACK. Kernel timeout and probe deltas cover both namespaces.

The `returncut` regression deliberately drops the client return path
after the receiver verifies one MiB. The sender must observe a one-second
read timeout and no digest bytes. The harness restores the link and
checks the late digest under the original ten-second overall deadline.
This fault test is separate from all transfer success rates.

### Measuring delivery before a direction change

Use the isolated guest and release adapter above. With BBR enabled in
the guest, export `HY_AUDIT_CC=bbr`. First run `HY_PROFILES=diagnose`
with `HY_BULK_COMPARE` unset. This diagnostic samples the upload-side
send queue, buffer and TCP_INFO every 50 ms, including one sample before
and after the transfer. It requires a recent Linux kernel with exactly
one established subflow for the strict arms. The flag in byte seven of
TCP_INFO is interpreted for the little-endian amd64 guest. Do not use
diagnostic CPU or allocation counts for a transport comparison.

- `first` runs the two uploads before either download.
- `fixed` disables smux receive window growth.
- `hybrid-old` uses strict MPTCP without the optimized record wrapper
  or Hybrid sender options. It uses the current code, distinct from
  the archived WSSMux baseline.

For timed trials export `HY_BULK_COMPARE=1` and use the same profile
loop for `wancontrol wanlab clean mild medium severe hold10 hold25 tail
echo dual full93`. The two additional arms are strict Hybrid with automatic
sender settings and either `bbr` or `bulk-bbr` on the dialer. The dual
profile exercises only the latter. Keep the listener fixed at BBR.
Only compare the matched three transport arms to isolate MPTCP overhead.
Use the two automatic arms to isolate the effect of delaying BBR.
Each test still uses a single carrier. No sampler runs in the timed trials.

## Automatic Hybrid

For an isolated trial, set `BP_HYBRID_AUTO=1` on both endpoints of mode C
with negotiated framed smux v2. Set the client pool floor to 2 and allow a
ceiling of 16 to reproduce the full tested range. Lower ceilings still cap
the target. For the other independent switches the trial used
`BP_HYBRID_COMPACT=1`, `BP_HYBRID_SHORT_WRITES=1` and
`BP_HYBRID_GROW_WINDOW=1`. Auto controls direct batching, medium-frame
ownership and yielding per session. Unset AUTO for manual settings.

Auto requests CUBIC on new strict Hybrid data dials by default. To test
BBR on a high-delay lossy route while keeping automatic pool sizing and
batching enabled, set `BP_HYBRID_AUTO_CC=bbr` on the client.

The experimental `BP_HYBRID_AUTO_CC=bulk-bbr` starts with CUBIC and
requests BBR once on the same socket before the first encrypted write
of at least 16 KiB. This threshold counts encrypted bytes in a single
write. A fragmented upload may switch late or stay on CUBIC. A large
handshake or a batch of smaller messages may trigger the request early.
There is no timer, retry or return to CUBIC after later idle periods.
The flag applies to new strict Hybrid data dials. Unset it and reconnect
to restore the default. Unknown values also select the default.

The manual `BP_HYBRID_CC` setting remains independent. Control channels,
listeners and ordinary WSSMux dials keep their existing settings. Linux
congestion control is a best-effort hint. Check the active algorithm at
both endpoints. Strict MPTCP verification remains mandatory even when
BBR is unavailable.

The client samples up to 16 active carrier sockets per sizing tick outside
the session registry lock. It uses the lowest positive subflow RTT and the
existing all-path stall check. The following preferences apply after two
matching observations, within the configured floor and ceiling.

| Observation | Preferred carriers |
|---|---:|
| At least two measured sockets, all stalled or at RTT ≥60 ms | Up to 14, capped by the active stream count |
| Otherwise at least half the measured sockets stalled or at RTT ≥60 ms | Up to 10, capped by the active stream count |
| Otherwise ≥128 Mbps total and ≥32 Mbps per stream | Up to 3, capped by the active stream count |
| Other measured traffic | 2 |
| No useful readings, idle, or more than 64 streams | Existing pool logic |

These are preferences for new streams. Existing streams stay on their
carriers. Growth needs spare CPU and a complete pool and can at most double
the target per tick. Existing demand and pressure checks can still request
extra capacity. Idle retirement retains the normal 30 s client quiet period
and server-side idle closure. No active connection is closed for resizing.

Each sending side samples once during setup and at most once per second
while writing. High delay or a stall enables direct batches with private
medium-frame storage. A healthy RTT ≤35 ms restores queued writes with
responder-only yielding when eligible. Changes after setup need two
agreeing observations. Between thresholds the sender retains its state.
No per-stream polling or background probe traffic is added.

See the [eight-vCPU results](BENCHMARK_REPORT.md#carrier-isolation-and-burst-scheduling)
for measured limits. The optional isolated `HY_PILOT=1` warmup in the test
harness generates traffic separately from application sampling. For upload
and download workloads, the pilot uses the same one-way direction, verifies
each block, then starts the timed cohort on the selected set of carriers.
A higher ceiling allows more connections, extra setup work and more memory
use. For a strict resource budget, cap the pool at the desired width.

## Medium frame ownership

`BP_HYBRID_OWN_MEDIUM=1` extends the existing private-buffer WebSocket
write path to 4,096–8,191 byte payloads on framed smux v2 carriers.
`responder` applies it only on the reverse-stream responder, where
WebSocket clients mask their writes. Unset, 0 and unrecognized values
preserve the existing 8 KiB threshold. Set the option before creating
sessions. Both settings work with either value of `BP_HYBRID_DIRECT`.

An individual frame can use headroom in the private copy already needed
for deadline and close handling. Multi-frame batches retain the vectored
writer. The 32-byte prefix takes an exact 4 KiB payload into the allocator's
8 KiB class. No application buffer is masked in place. TLS verification,
stream order, flow control and strict MPTCP checks are unchanged.

The [4 KiB lab report](BENCHMARK_REPORT.md#medium-writes-and-lossy-link-throughput)
compares both thresholds at the same carrier count. The extra carrier
counts in the loss screen are lab parameters. This option makes no change
to the production carrier pool or to route timers.

## Ready frame batching

`BP_HYBRID_DIRECT=1` is a local experiment on a negotiated, framed Hybrid
smux v2 sender. It is off by default. Set it on both lab peers to reproduce
the comparison. Clear it and establish new sessions to return to the
reference sender. There is no wire negotiation for this local setting.

When the scheduler is empty and at least two writes are ready, the sender
can combine a bounded prefix of data frames from distinct streams without
building the scheduler queue. Stream collisions, control traffic or a
size overflow return that prefix to the normal scheduler. This option is
independent of `BP_HYBRID_YIELD`. It adds no wait for future writes.

The [eight-vCPU comparison](BENCHMARK_REPORT.md#same-interface-recovery-and-ready-batches)
used two carriers and responder-only yielding for paced traffic. The loss
comparison used eight carriers and disabled yielding. Same-address backup
subflows increased the half-second stall rate in the confirmation run.
The application does not configure kernel endpoints or change route timers.

## Light traffic tail latency

Set `BP_HYBRID_YIELD=responder` before constructing a strict framed v2
Hybrid session to let only the stream acceptor yield to other ready writers.
Here the dialing tunnel client accepts reverse streams. The reverse server
opens them using the announcement or admission path. It sends immediately
under this setting. Both peers can use the same setting without a wire change.
The option applies by stream role, regardless of traffic direction. It does
not detect response packets, negotiate settings or retune an active carrier.

The existing value `1` permits yielding at either end. Unset, `0` and
unrecognized values leave it disabled. Only an otherwise empty sender with
8 to 16 registered streams and 257 to 8,184 payload bytes is eligible.
Deadlines, admission, frame ownership, batch size and completion behavior
are unchanged. A scheduling turn has no guaranteed upper time bound.

The [lab comparison](BENCHMARK_REPORT.md#tail-latency-and-high-delay-recovery)
uses two carriers for paced bursts. It separately tests eight carriers with
yielding disabled at 93 ms RTT and 5% random loss. The guest route timer and
TCP recovery settings are isolated diagnostics. They are not set by the
application. These results do not predict behavior on a physical path.

## Paced traffic and high-delay loss experiments

`BP_HYBRID_YIELD=1` is an optional scheduler experiment. It is off by
default. Set it before a negotiated v2 Hybrid session is constructed.
After taking the first data write from an empty scheduler, the sole sender
can give other runnable writers one scheduling turn. This only happens
when no second request is queued, 8 through 16 streams share that carrier
and the payload is 257 through 8,184 bytes. Two such frames can fit the
existing 16 KiB batch budget. The sender then uses the existing queue,
round-robin ordering and completion paths. The change adds no waiting
timer, new goroutines or change to the wire format. A scheduler turn has
no fixed upper latency bound.

The light-traffic comparison used 16 paced streams on two carriers with
`BP_HYBRID_SHORT_WRITES=1`, `BP_HYBRID_GROW_WINDOW=1`,
`BP_HYBRID_COMPACT=1` and `BP_HYBRID_CC=cubic`. The control used the same
two carriers with the yield switch off. The prior configuration used eight
carriers. Actual workloads may distribute streams unevenly. An idle group
of registered streams still counts toward the threshold. In particular,
a CPU gain under synchronized bursts does not predict a gain for isolated
writes or a stream with a tight latency budget.

High-delay tests used eight carriers with yielding disabled. The Linux
route retransmission floor belongs only to the disposable test namespaces.
The switch does not change it, acknowledge packets early, replay data,
reassign established streams or choose a congestion algorithm dynamically.
See [the measurements](BENCHMARK_REPORT.md#paced-cpu-and-long-delay-loss)
for the costs of earlier retransmission and the limits of these profiles.

## Hybrid queue and congestion experiments

Two optional environment settings were evaluated in the single-link lab.
Both leave defaults unchanged when absent.

* `BP_HYBRID_COMPACT=1` starts the framed v2 sender with 1,024 admission
  entries on striped sessions. At 1,024 registered streams, the sole sender
  tries to restore the normal 18,433-entry queue. If an admission holds the
  lock, the sender keeps draining and retries on a later turn. Capacity never
  shrinks on churn. Slot budgets and buffer ownership are unchanged.
* `BP_HYBRID_CC=cubic` or `BP_HYBRID_CC=bbr` selects a best-effort client
  socket hint for new strict WSSMux data dials. Other values use the existing
  TCP setting. Control channels, listeners and unrelated transports retain
  their previous settings. The switch is read at dial time. It does not
  retune an established socket. The generic congestion panel reports the
  system-wide preference. The lab records the actual client socket choice
  separately in `client_cc`.

The experiment used CUBIC on the clean low-delay link and BBR with 5% loss.
These choices were made before each run. There is no automatic classifier
or live algorithm switch. Compare the same-width controls in the report
before drawing conclusions. Client settings cannot directly set the
server-side sender's congestion algorithm.

## Lab-only adaptive experiments

All three switches default to off. The [confirmation results](BENCHMARK_REPORT.md#adaptive-hybrid-experiments-in-the-isolated-lab) show regressions at high concurrency and under loss. Keep experiments isolated. The systemd units and production settings are unchanged.

- `BP_HYBRID_SHORT_WRITES=1` lets the framed v2 sender move one queued stream head of up to 4096 payload bytes before a bulk turn larger than 16 KiB on the wire. The search stops after 16 successors. The displaced stream gets the next turn. Frame size is a scheduling hint and does not identify application type.
- `BP_HYBRID_GROW_WINDOW=1` starts with up to 256 KiB of advertised receive credit. After the first read, an update that consumes half a window within 100 ms doubles the credit if at least half the shared receive budget is free. Growth stops at the configured maximum. The receiver never shrinks outstanding credit. The opposite endpoint controls its own receive direction.
- `BP_HYBRID_HEALTH=1` penalizes a persistent RTT rise on a single busy subflow. At eligible client pool sizing ticks with demand or high throughput, the sampler checks at most 16 active carrier sockets for loss affecting every in-flight subflow. Existing CPU headroom, sustained pressure, floor and ceiling checks still apply. Admission affects new streams only.

The isolated test harness accepts `HY_STREAM_WINDOW` in bytes (65536 through 33554432) for WSSMux and Hybrid, up to 64 mux carriers and up to 50000 workers. `HY_SINGLE_PATH=1` allows one verified path only with `HY_ISOLATED=1`. The usual dual-path requirement remains the default. Mixed samples include per-size rates and p99. Raw lab scripts and reference build instructions accompany the evidence archive.

For a read-only view inside a Linux test namespace, run `python3 tools/hybrid/monitor.py 8443 --interval 5 --count 3`. Use `--json` for line-delimited samples. It needs iproute2 with MPTCP support. Parent sockets include control. RTT and cumulative retransmitted bytes come from the matching initial TCP tuple where available. Rate fields prefer MPTCP counters and fall back to the matching TCP tuple. Missing measurements remain blank or null. Row numbers are snapshot-local. No endpoint addresses or MPTCP tokens are printed.

## Hybrid bulk transfer

The strict framed v2 sender owns the scheduler and the socket write path.
An isolated request skips the scheduling heap. With queued work, streams
take round-robin turns and a short-frame batch can grow from 16 to 64
frames without waiting to fill. For frame sizes of at least 8 KiB a
single turn can admit up to 64 KiB from one write within the current
credit window. The sender splits that owned buffer at the configured PSH
limit. Writes still wait for the wire result or their existing deadline
and cancellation signals. On timeout, admitted bytes cannot be retried.
A larger turn can delay another ready stream.

Ordinary v2 Read calls with asynchronous credit can take up to seven more
already buffered pieces after reading at least 8 KiB. ReadCoalesced retains
its two-piece behavior. In strict WSSMux, the listener and data dialer
start reading ahead on the first large TLS read. Linux TCP uses readv to
fill the caller's buffer and keep up to 64 KiB of surplus ciphertext.
Other connections use a portable 128 KiB buffered reader. Verification
happens before wrapping the accepted socket.

For a large, isolated request, the sender reserves 32 bytes before the
private queue copy. It builds the smux and WebSocket headers there and
masks client data in place. When splitting a request, only bytes from
an already completed piece can become the next prefix. The caller can
reuse its slice after a timeout. No pool owns the caller's memory.

If a private request crosses the PSH limit by at most 256 bytes, the
sender may place both PSHs in one binary message. It requires space for
the extra header in that allocation and never joins different stream IDs.
It shifts only the suffix. A 65,536-byte request with the bulk profile
carries 65,520 and 16 bytes in the two PSHs. Progress is reported after
the full write. A pending SYN can still precede the pair.

On verified sockets, a multi-record WebSocket write normally pairs
encrypted TLS records using net.Buffers. For a message above 64 KiB the
sender can stage four full records and submit them with the short final
record. At most 4 × (16 KiB + 512 bytes) of private ciphertext is kept
per writing endpoint. Short records drain preceding data. The end of
the message flushes any remainder before returning success. Short or
failed writes terminate the session. These optimizations do not alter
the TLS policy, WebSocket wire format or stream flow control.

With GOMAXPROCS above two at session creation, 32 groups of stream IDs
share independent admission and terminal signals. Each has 64 slots for
larger payloads and 512 slots for payloads up to 256 bytes. This caps
additional small payload storage at 4 MiB per sending endpoint per carrier.
The admission channel also reserves space for 18,433 request descriptors
even at idle. A skewed stream distribution can exhaust a single group.
At one or two processors, the existing shared 2,049 payload slots remain.
Write-credit waiters are created on the first exhausted stream window.
v1 and unframed peers retain the single-frame path. No wire flags were added.

To roll back C, drain traffic, clear both flags on both peers, and restart
them with the original WSSMux settings. Do not mix strict and plain peers.
Mode B also requires restoring the original WSSMux transport and TLS settings.

## Choosing carrier count on eight processors

The example overlays in this folder are settings for an existing strict
WSSMux deployment. Merge the corresponding keys into each peer. They omit
addresses, credentials and port forwarding. These are starting points
for testing. They leave the application defaults unchanged.

* hybrid-bulk.toml uses three warm carriers and a 65,535-byte frame limit.
* hybrid-throughput.toml uses four carriers and the same frame limit.
  In four balanced 12-second runs with 16 workers, this raised Hybrid
  throughput from 15.05 to 16.75 Gbps. Average CPU rose from 4.76 to
  5.17 cores and median p99 from 4.52 to 4.97 ms on the test VM.
* hybrid-fanout.toml uses two carriers and a 16,384-byte frame limit for large populations of short messages.
* A single stream stays on one carrier. More sessions allow more
  simultaneous streams and do not stripe one ordered stream over sockets.

All three examples allow at least 25,000 streams across the pool. Check the
server's max_connections, listener limits and file descriptor budget too.
The runner distributes workers statically. Production placement uses live
load and path health. Retest on the intended hosts before applying a cap.

## Reproduce

Run on a disposable Linux host with CONFIG_MPTCP, iproute2 with MPTCP and
netem support, veth, util-linux, GNU timeout, Python 3.10+, Go as pinned in
go.mod and an FD hard limit of at least 131072. Allow several GiB for 25,000
independent two-path connections and kernel queues. The runner compiles first
and uses sudo only for a private network and mount namespace containing
the two peers. Review the checkout before running privileged tests.

```sh
HY_CARRIERS=3 HY_FRAME_SIZE=65535 GOMAXPROCS=8 HY_CASES='upload download uploadSingle downloadSingle' HY_SECONDS=4 HY_REPS=3 bash tools/hybrid/run.sh /tmp/hybrid-transfer
HY_CARRIER_SWEEP=1 GOMAXPROCS=8 HY_SECONDS=3 bash tools/hybrid/run.sh /tmp/hybrid-widths
HY_CARRIERS=3 HY_FRAME_SIZE=65535 GOMAXPROCS=8 HY_CASES='single bulk sustained pacedSingle pacedBulk pacedNear' HY_SECONDS=5 HY_REPS=3 bash tools/hybrid/run.sh /tmp/hybrid-bulk8
HY_REPS=3 HY_SECONDS=2 GOMAXPROCS=2 bash tools/hybrid/run.sh /tmp/hybrid-results
HY_CASES=c25k HY_SECONDS=6 HY_REPS=4 bash tools/hybrid/run.sh /tmp/hybrid-scale
HY_CARRIERS=2 HY_CASES='multi mixed loss unequal c25k' HY_SECONDS=3 HY_REPS=3 bash tools/hybrid/run.sh /tmp/hybrid-pool
HY_CARRIERS=2 GOMAXPROCS=4 HY_CASES=c25k HY_SECONDS=6 HY_REPS=4 bash tools/hybrid/run.sh /tmp/hybrid-4cpu
HY_CARRIERS=2 GOMAXPROCS=8 HY_CASES='c25k paced25k' HY_SECONDS=5 HY_REPS=3 bash tools/hybrid/run.sh /tmp/hybrid-8cpu
HY_AB=1 HY_CASES=c25k HY_SECONDS=6 HY_REPS=4 bash tools/hybrid/run.sh /tmp/hybrid-paired
HY_CASES='failure loss unequal' HY_REPS=3 bash tools/hybrid/run.sh /tmp/hybrid-wan
```

HY_CARRIER_SWEEP=1 runs three differently ordered passes over 1, 2, 4,
6, 8, 12 and 16 carriers, only for Hybrid bulk and c25k. It replaces
HY_REPS, HY_CASES and the fixed width. The report excludes incomplete
widths from selection, preserves failures and exits nonzero for partial
results. It records the best median throughput separately for each case.
Review CPU cost and latency before choosing a profile.

HY_FRAME_SIZE sets the same mux frame ceiling for A, C and D. The runner
defaults to 16384 for historical comparisons. With 65535, TLS alignment
limits A and C to 65520 bytes and D to 65528. Native B ignores the limit.
Keep different frame limits for the same workload in separate reports.

HY_CARRIERS sets the carrier count for A, C and D from 1 to 16, capped at
the number of workers. It defaults to one. The benchmark stripes workers
across the pool with a rotation for mixed sizes. Every MPTCP carrier must
start with at least two established paths. The array initial_carrier_paths
records each carrier's measurements for multi-carrier runs. Native mode
always uses independent connections. Use separate report directories for
different widths or CPU configurations. Static striping isolates data
transfer from admission. Live selection is exercised separately.

For a three-carrier run with the benchmark windows, merge the keys in
[hybrid-io8.toml](hybrid-io8.toml) into the matching sections on each
side. The spelling `mux_recievebuffer` matches the existing TOML parser.
The fixture uses 32 MiB for each session and 1 MiB per stream. Leaving
the stream setting out can select a different window in the application.

The upload and download cases send continuously on 16 streams. The
uploadSingle and downloadSingle cases use one stream. Upload originates
at the physical client and download at the physical server. After one
setup echo, each sender can issue more writes while its receiver drains
and verifies every 64 KiB block. The receiver checks the stream ID,
sequence number, body and final marker. A full-size end marker and
the setup echo do not count as payload. The measured interval includes
the marker and drain. Latencies are durations of individual Write calls
and include flow-control waits. These are not round-trip times. The
report rejects incomplete payload counts and missing verification flags.

The pacedNear case offers 900 echoes/s per worker with 16 workers and
64 KiB messages (15.10 Gbps counting both directions). Always check
elapsed_s and delivered Mbps. A sender can drain late even when the
operation count is correct. Compare absolute CPU only at similar rates.

The single, bulk and sustained cases send 64 KiB echoes with 1, 16 and
16 workers. Sustained fixes the window at 20 seconds. The first two use
HY_SECONDS. pacedSingle schedules 1,000 echoes/s. pacedBulk schedules
250 echoes/s on each of 16 workers. Their offered rates are 1.048576 and
4.194304 Gbps. The report checks completion counts. Compare CPU directly
only when actual throughputs also match.

The c25k case sends 64-byte echoes continuously. The paced25k case uses
the same stream count and message size with one echo per second per stream
in 25 cohorts spaced 40 ms apart. This offers 25.6 Mbps bidirectionally.
Compare achieved throughput and elapsed time before comparing core usage.
Latency starts at each actual send, so scheduling delay before it is excluded.

The default suite rotates all four modes. HY_AB=1 alternates the order of
Hybrid with the previous single-frame sender and optimized Hybrid. This
switch is confined to the benchmark.

Use a new directory each time. The runner records build information and
writes raw.log, results.json and BENCHMARK_REPORT.md. It exits nonzero
for invalid or incomplete samples. To regenerate from several disjoint logs
use `python3 tools/hybrid/report.py OUT LOG1 LOG2 ...` with an existing
output directory. Combine only runs from matching environments.

Each case uses a fresh process, new network namespaces and two veth pairs.
The server signals its second address. The client can add one subflow.
A and C use the repository's TLS WebSocket carrier fixture and
production watched sessions. Mode B dials a separate strict tunnel socket
per worker. Every initial native socket and all carriers of C and D must
establish at least two subflows. During churn, replacements must negotiate
MPTCP but may close before the second subflow joins. The test verifies
worker identity, sequence and all payload bytes. Sample windows exclude
setup and include draining outstanding echoes. Warm-up, all peers, driver
and worker buffers are included in process memory. Throughput counts both
directions. RSS excludes kernel socket memory. See the Go test for raw keys.

The default matrix covers single and concurrent transfer, mixed sizes,
fixed-rate CPU, 1K idle, churn, GOGC=25 pressure, variable delay with loss,
unequal delay, primary outage, 20-second sustained, and 100/1K/10K/25K
logical connections. HY_SECONDS is bounded to 1–480. The outage is fixed at
8 seconds. Each process has a 575-second Go timeout and 590-second kill limit.
The harness records TCP and MPTCP out-of-order queue events. Read and write system call rates come from /proc/self/io and include
measurement I/O. Total syscall counts and physical packet ordering require
separate instrumentation.

## Diagnosing native setup failure

Check the failed sample's setup_counters in results.json. A positive
MPTcpExt:MPFallbackTokenInit in fresh namespaces is evidence of a kernel
token allocation failure. This is separate from application authentication.
Compare the boot log's MPTCP token hash table size, MPJoinAckRx, file
descriptor headroom and available memory. Two namespaces in one guest
share a kernel. Every live native connection consumes tokens at both ends.
A hash bucket can reach its limit before the table fills. See the
[Linux 6.18 implementation](https://raw.githubusercontent.com/gregkh/linux/linux-6.18.y/net/mptcp/token.c).
Size both endpoint hosts separately and repeat the target concurrency test
before deployment. A measured fallback invalidates a strict sample.
Keep strict checks enabled. A shared carrier avoids per-stream tokens.

## Correctness

Run from the root of a disposable Linux checkout. Some existing management
tests write configuration under /etc/backpack. Use an isolated guest with
that empty directory for those tests.

```sh
go test -race -count=1 -timeout 8m github.com/xtaci/smux ./internal/utils/network ./internal/mptcpmux ./internal/server/transport \
  -run 'Test(Hybrid|Batch|MuxQueueHybrid|PathPressure|WriteDeadlineReleasesCallerPayload)'
BP_REQUIRE_MPTCP=1 go test -race -count=1 -timeout 8m ./cmd ./internal/e2e ./internal/utils/network \
  -run 'Test(StrictTransport|MPTCPRequest|WSMuxReceivePressure|WSMuxHalfClose|WSSMuxReplacesOne)'
go test -count=1 -timeout 8m ./internal/mptcpmux ./internal/client/transport ./internal/server/transport ./internal/utils/handlers \
  -run 'Test(StrictTransport|WSS?Mux|MuxRelay|MuxQueueShutdown)'
go test ./internal/manage/tunnelspec -run '^TestStrictTransportRender$'
```

To check actual removal and recreation of the secondary subflow separately
from a temporary link outage, run the following in a disposable Linux guest.
For D, add HY_REJOIN_MODE=mptcpmux alongside HY_REJOIN=1 in a fresh run.
The test requires the same carrier and eight logical streams to carry verified
payloads across an established path count of 2, 1, 2 and 2 again.

```sh
CGO_ENABLED=0 go test -c -o "$PWD/net.test" ./internal/utils/network
sudo unshare --net --mount --fork env HY_ISOLATED=1 HY_REJOIN=1 HY_BIN="$PWD/net.test" sh tools/hybrid/suite.sh
```
