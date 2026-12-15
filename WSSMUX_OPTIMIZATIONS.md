# Changes and trade-offs

## Two consecutive data frames per LAN write

The prior implementation sent an aligned frame through the admission queue and waited for completion before submitting the next. Lowering shared receive credit improved fairness but increased control traffic and exposed sender costs. Delaying credit updates, draining larger reads and merging independent queued requests gave inconsistent results. A six-round comparison in round5/sockets tested send-buffer changes, vector submission and private writes separately and in combination. The combination with private writes delivered 982 vs 832 MiB/s for eight streams and 3.56 vs 4.31 CPU s/GiB. See the [fresh confirmation runs](WSSMUX_BENCHMARKS.md) for all metrics.

- [Stream](third_party/smux/stream.go) and [session](third_party/smux/session.go) permit two pieces of the same v2 write in one admission on eligible non-batched LAN carriers. The writer must support private pairs, with growth, packing and asynchronous updates enabled. Frame limits above 16,384 and through 32,752 bytes qualify. The two payloads still fit within available peer credit. Both keep the configured wire limit. Short writes proceed immediately.
- The [existing pair writer](third_party/smux/batch.go) uses a private pooled buffer and makes room for a second header. It releases that buffer once and reports payload progress through the original result channel. This saves one handoff and a WebSocket staging copy but shifts the suffix inside the private buffer. One Windows scheduling turn now counts a pair as one successful submission. No unrelated requests are combined.
- [WebSocket output](internal/utils/network/ws_stream.go) checks the stream ID before attaching a pending SYN, protecting abandoned opens. [TLS output](internal/utils/network/hybrid_io.go) can stage three full encrypted records and send the fourth in the same vector. A short tail or error drains or fails the same message synchronously.
- [Session setup](internal/utils/network/mux_socket.go) requests a 512 KiB TCP send buffer only on Windows, only for opted-in framed v2 LAN sockets and only when no positive send buffer was configured. [Dialer](internal/utils/network/ws_dialer.go) and [listener](internal/server/transport/wsmux.go) propagate that choice. Failure of this optional socket hint leaves the connection usable. The OS may choose a different effective size. Linux socket settings stay unchanged.
- [Pair tests](third_party/smux/wssmux_pair_test.go) cover early deadline return, immediate caller reuse, FIN, quota release, unsupported writers and partial writes spanning the second header. [Network tests](internal/utils/network/wssmux_lan_test.go) exercise a sibling of a cancelled open, explicit socket settings, sticky failure, integrity and half-close.

Enable BP_WSSMUX_FAST_LAN=1 on both endpoints for a controlled trial. Leave BP_WSSMUX_BATCH unset. Remove the LAN variable and restart both peers to restore ordinary behavior. No running service was changed. The branch includes the complete change. For reproducing historical comparisons, these local patch names correspond to the following source revisions.

| Starting source | Commit | Local patch |
|---|---|---|
| Pinned main | 633e332b | WSSMUX.patch |
| Round two, before the LAN option | 31dec902 | WSSMUX_FAST_LAN.patch |
| Round three, fixed LAN window | 947a8c2a | WSSMUX_TUNING.patch |
| Round four, shared LAN credit | 3311f64d | WSSMUX_BULK.patch |

## Earlier changes

## Shared receive credit and short exchanges

The opt-in low-RTT profile now spends less time announcing credit that v2 already provides. The selection conditions are unchanged. Set BP_WSSMUX_FAST_LAN=1 on both endpoints before startup and leave BP_WSSMUX_BATCH unset. Remove the LAN setting and restart both processes to roll back. No deployment was changed.

- [Selection](internal/utils/network/mux_socket.go) sets the existing growth option only on the local copy of the ordinary secure framed v2 LAN configuration. Configurations below 256 KiB retain the original first-read update. The 512 KiB maximum stays in place. The normal WSSMux and batch configuration paths are unchanged.
- [Receive accounting](third_party/smux/stream.go) shares the same locked counter update between Read, ReadCoalesced and WriteTo. On eligible streams the first grant is due once cumulative consumption exceeds the existing 256-byte small-frame limit. No timer runs. Both directions start with 256 KiB credit and can send before a grant. A zero consumed count after 32-bit wrap still sends a due update.
- [Window growth](third_party/smux/adaptive.go) retains initial credit while multiple streams are registered. On an update with one registered stream, the receiver advertises its configured LAN limit. Later updates use half the current window as their threshold. This preserves existing credit even if additional streams register. No new fields, message types or public signatures were added.
- [Unit tests](third_party/smux/wssmux_initial_test.go) cover split tiny reads, both drain paths, threshold crossing, wraparound, fanout changes, lower limits, synchronous updates and disabled options. [Transport tests](internal/utils/network/wssmux_lan_test.go) check selection and config isolation. [The harness](internal/utils/network/wssmux_audit_test.go) adds a longer eight-way mixed workload. [The runner](tools/wssmuxaudit/compare.py) supports alternating LAN revisions.

In the screening runs a fixed 256 KiB window with short-exchange suppression improved fairness but reduced single-stream goodput from 850 to 758 MiB/s. Suppressing early updates alone had poor sustained tail latency. A smaller receive ring gave no reliable speed advantage. None of those variants shipped in isolation. See the [paired results and resource costs](WSSMUX_BENCHMARKS.md). With conditional growth, sustained four-way rate rose 7.9% relative to the prior profile. More frequent credit messages raised CPU/GiB 2.4%. Churn used 25% fewer server TLS records and 3.7% fewer allocations per operation.

Use the current patch table above.

## Background on the original LAN option

## Optional throughput mode for low-RTT WSSMux

Set `BP_WSSMUX_FAST_LAN=1` on **both** processes before startup to test this profile. Leave `BP_WSSMUX_BATCH` unset. Unset the LAN variable and restart both peers to restore ordinary behavior. This is a process-wide choice for eligible carriers. There is no automatic RTT or locality detection. The environment of the running deployment was left untouched.

- The prior CPU profile showed 35.96% cumulative samples in TLS write and 29.07% flat in the verification hash. Keep the payload and hash unchanged. The two encrypted records of a typical aligned 32 KiB message can be submitted together to TCP.
- The [record wrapper](internal/utils/network/hybrid_io.go) reuses the bounded synchronous gather operation. Ordinary LAN reads bypass the experimental reader and leave the congestion algorithm and socket buffer sizes untouched. The first large record is copied into private storage, typically with 18 KiB capacity. This space is retained for reuse. A short write or a final flush failure closes the carrier through the existing watcher.
- The server uses a small exported listener adapter across the internal package boundary. The client wraps data sockets before uTLS. [Session setup](internal/utils/network/mux_socket.go) caps only the copied per-session v2 stream receive limit at 512 KiB. Smaller limits stay intact. The cap bounds bulk traffic ahead of probes. Gathering alone worsened mixed latency, and changing the window alone offered little throughput gain.
- [Selection and transfer tests](internal/utils/network/wssmux_lan_test.go) cover v1, batch, nil and ordinary carriers, preservation of a lower limit, bidirectional hashes across repeated window updates, FIN and drainage. Existing short-write and sticky error tests also passed. No changes to wire format or existing public signatures were required.

See the [15-pair comparison](WSSMUX_BENCHMARKS.md). The patch selection guidance above supersedes the earlier delivery.

## Earlier work

## Follow-up changes

Five production files differ from main in total. The two follow-up fixes are independently reversible using round2/announcement.patch and round2/sender.patch. See [final measurements](WSSMUX_BENCHMARKS.md) for all controls and adverse outcomes.

### Cancel reverse opens before announcing them

[Server pairing](internal/server/transport/pairing.go) can transfer a local connection to a sibling while [OpenStream](internal/server/transport/muxsession.go) is still waiting. On return the original worker releases its slot and closes the unused stream without a target. The WebSocket wrapper previously prepended its saved SYN to whichever write came next, including unrelated data and the unused stream's FIN. The accepting client then read EOF instead of a target length.

[Session setup](internal/utils/network/mux_socket.go) selects target pairing for watched reverse framed carriers with batching disabled. The [writer](internal/utils/network/ws_stream.go) already owns one copied SYN under its write mutex. It now sends unrelated traffic immediately, pairs the matching target with the SYN, and consumes a matching zero-length FIN locally if no announcement was sent. The smux sender receives the full accepted header count. No payload, quota, new queue or timer is retained. The next valid stream ID may skip an unused ID, as permitted by the receiver's ID lookup. The server opens one target at a time per carrier. The generic wrapper, raw peers, multi-frame batches and already announced half-closes keep their existing behavior.

[TestWSSMuxCancelledAnnouncement](internal/utils/network/wssmux_audit_test.go) checks data and a half-close on a sibling while one open is outstanding, then cancels it and verifies the next stream and payload. The same 4,096-connection injection reproduced 58 target errors before and zero after. This is a correctness change. No isolated memory or speed improvement is inferred from guest runs.

### Limit sender monopolization on Windows

The [ordinary smux sender](third_party/smux/session.go) yields to runnable goroutines after every eighth successful frame larger than 16 KiB when the session uses packed v2 receive frames and has at least two streams. Only the sender owns the counter. Windows selects this path at compile time. The existing batch sender exits through its own path. The sender publishes completion first and leaves stream order, windows, masking, TLS sizing and API behavior intact. There is no sleep, batching delay or new dependency. In this repository secure WebSocket mux sessions set the packed-receive flag. External users of the same fork opting into that flag on Windows also get this scheduling behavior.

[The unit test](third_party/smux/wssmux_sender_test.go) verifies gating, the counter and repeated turns. The 12-pair test measured short p99 of 5.106 → 3.466 ms and sustained p99 of 13.004 → 4.973 ms. Sustained CPU/GiB changed from 4.812 to 5.166, throughput from 683 to 697 MiB/s and RSS from 33.04 to 33.07 MiB. Short p50 increased. Test this change separately on CPU-constrained machines. Existing experimental options remain disabled.

## Original changes

The first round changed two production files. The Linux correction and v2 memory change can be reviewed and applied independently. Neither changes wire bytes, public APIs, clocks, protocol selection, batching defaults or dependencies. The [benchmark ledger](WSSMUX_BENCHMARKS.md) gives test commands, workloads, denominators and adverse results.

## 1. Keep TCP recovery out of new backlog limits

**Problem.** The one-second RTO signal helps avoid assigning a new stream to a stalled carrier. The wide-window sender also used it to enter a 64 KiB unsent-byte threshold. A high-rate replay with one outstanding retransmission timeout triggered this path. Loss and outstanding retransmissions can accompany low measured delivery rates. An active congestion-control recovery state can also appear in a snapshot with zero instantaneous loss counters.

**Change.** [wssmux_backlog_linux.go](internal/utils/network/wssmux_backlog_linux.go) uses the existing Recovery state constant, Linux Loss state and three active counters as a veto before entering the 64 KiB mode. The same predicate interrupts the 256 KiB receiver-pressure streak. The logic retains #320's counter checks and covers the two cases it missed. No changes were made to queue-delay estimation, sampling frequency, the scheduling penalty, existing slow-limit hysteresis or the operator's original setting.

**Evidence.** [wssmux_recovery_linux_test.go](internal/utils/network/wssmux_recovery_linux_test.go) failed five wide-window cases on main and two on the proposed PR. All five passed on the candidate. Narrow receiver streaks restarted, a clean low-rate sample still entered the limit, the RTO penalty remained available to admission and an empty queue restored the original threshold. The real paused TCP receiver and framed bulk tests passed too.

**Cost and limits.** A genuinely slow path that stays in recovery can retain a deeper queue until a clean sample arrives. A previously active small threshold can remain during recovery. A one-sample window contraction above the narrow-window cutoff can still trigger the wide-window rule. These are explicit follow-up measurements. A brief synthetic TCP_INFO replay has no application throughput or RSS denominator. There is no isolated CPU, RAM, goodput or p99 claim for this fix. The Linux impairment table and CSV report both full builds, including those metrics. The non-Linux experiments cannot exercise this code.

## 2. Defer the v2 writer wakeup channel

**Problem.** The initial allocation profile of the existing WSSMux stream benchmark attributed 34% of sampled objects directly to smux.newStream. The constructor allocated a buffered writer notification channel even for streams that never ran out of credit. Only the v2 credit wait consumes it.

**Change.** [stream.go](third_party/smux/stream.go) selects the existing lazy writer waiter for the v2 packed-receive configuration used by WSSMux. No new synchronization primitive was added. The writer creates and publishes the channel under v2WriteLock only when it needs to wait, then loops to recheck the published credit. Updates that precede publication are visible on that recheck. Updates following publication can signal the buffered channel. The constructor keeps v1 and ordinary unpacked non-batch sessions unchanged. In this tree secure WebSocket mux config is the production caller enabling packed receive frames. Other consumers of this fork setting the same flag would also get the allocation behavior.

**Evidence.** [wssmux_credit_test.go](third_party/smux/wssmux_credit_test.go) reproduces the eager allocation on main and tests credit arriving before or after publication and deadline interruption under the race detector. The single-endpoint constructor saved **112 B and one allocation**. The principal five-pair run measured the following process-level medians. These include the harness and OS scheduling variation.

| Metric | Baseline | Candidate |
|---|---:|---:|
| Churn allocated bytes per stream pair | 4,210.84 | 3,988.38 |
| Churn allocations per pair | 54.09 | 52.11 |
| Churn CPU seconds per GiB | 3,584 | 3,776 |
| Churn aggregate MiB/s | 0.483 | 0.511 |
| Churn p99 ms | 0.4095 | 0.3750 |
| Heap with 1,024 open pairs, bytes | 4,585,336 | 4,331,824 |
| RSS with 1,024 open pairs, bytes | 33,480,704 | 29,364,224 |
| Four-worker bulk CPU seconds per GiB | 5.125 | 5.375 |
| Four-worker bulk MiB/s | 654.974 | 651.665 |
| Four-worker bulk read p99 ms | 24.5083 | 16.8785 |
| Mixed CPU seconds per GiB | 5.165 | 5.4982 |
| Mixed MiB/s | 667.053 | 583.441 |
| Mixed probe p99 ms | 4.5178 | 6.5026 |

**Trade-off.** Streams which exhaust credit still allocate the channel, at first stall. This saves allocation for idle and short streams and adds work to the first credit wait. The 15-pair mixed-only follow-up recorded equal CPU medians and a smaller p99 increase from 4.78 to 5.08 ms. The observed mixed tail and CPU changes are reasons to stage this independently of the recovery fix. Treat the constructor savings as the supported benefit. RSS is a noisy process snapshot. The measured rates do not establish greater production capacity.

## Experiments left out of production

- Existing vector writes avoided a writer allocation in the controlled sink. They still copy into framing storage. Eliminating the owned smux copy would change cancellation safety.
- TLS alignment reduced record writes in the control run. Unaligned frames had lower bulk p99 in that run. Existing alignment remains.
- Opt-in batching had lower bulk read p99 but higher mixed CPU and probe p99 in the separate control. Batching remains off by default.
- Warm adaptive buffer tests showed little allocation pressure. No new buffer tier, timer, queue depth, scheduling penalty or socket option was introduced.

## Review and rollback

Use the separate recovery and credit patches from the evidence archive to test either first-round production change plus its regression tests on the pinned base. The complete patch also contains measurement tools and reports. To remove an isolated change from an otherwise matching candidate, run `git apply -R --check` with that patch before applying the reverse patch. Rebuild and restart through the normal deployment process. No peer upgrade or data migration is required.
