# WSSMux TLS and Carrier I/O study

Baseline `2e22b041` and candidate `4c3cf4e3` from [PR #274](https://github.com/dr-hoseyn/BackPack/pull/274). PR #274 is open. The comparison pins the candidate and the main snapshot it was built from to isolate the Relay change. Current main later moved to `a759598d` through PR #242. PR #274 later moved to `d80ed438` through a commit affecting only separate WAN and recovery tests. The study changes tools and reporting only. [Linux evidence](https://github.com/dr-hoseyn/BackPack/actions/runs/47824302825)

## Method

Native Ubuntu x86-64 on AMD EPYC and Go 1.26.11 with GOMAXPROCS=4. Five clean baseline/candidate pairs ran in alternating order per workload. Eight warmed streams each sent 256 verified 256 KiB exchanges per clean or profile run. Mixed added 256 verified 64-byte probes on open streams and 256 on fresh connections. CPU, allocation profiling, and socket tracing ran as separate passes. The trace used 16 exchanges per bulk stream. All denominators count verified application payload in both directions. Each BackPack peer was profiled as an independent process. The workload and echo backend ran in the harness.

Socket attribution follows TCP endpoints. This reverse fixture places the entry relay in the BackPack server and the backend relay in the BackPack client. Entry and backend attribution works if both endpoints share a process. Linux tracing ran with UID `1001` and Yama mode `1`. Each trace peer allowed the harness parent to attach and strace ran as its descendant. Clean allocation totals are MemStats deltas. Component allocation estimates are sampled before/after profile deltas.

## Clean baseline and candidate measurements

Each line gives goodput in Gbit/s, CPU seconds/GiB, bulk p99 in ms, open/fresh probe p99 in ms, allocation objects/GiB and allocated MiB/GiB.

- **Bulk baseline** — 7.28 / 3.766 / 8.22 / — / — / 302,674 / 13.300
- **Bulk candidate** — 7.18 / 3.741 / 8.12 / — / — / 302,730 / 12.562
- **Mixed baseline** — 6.90 / 3.923 / 9.11 / 7.21 / 8.79 / 352,144 / 15.978
- **Mixed candidate** — 6.91 / 3.915 / 9.04 / 6.97 / 9.36 / 352,519 / 16.305

Mixed fresh-connection p99 rose from 8.79 to 9.36 ms across the median runs. It was higher in four of the five pairs. Individual run p99s spanned 7.87–10.23 ms at baseline and 8.47–10.45 ms on the candidate. Five loopback runs provide too little evidence to assess a tail regression across environments.

## Exclusive CPU and allocation attribution

Each CPU value is percent of samples / sampled CPU seconds per GiB. Workloads are ordered Bulk baseline, Bulk candidate, Mixed baseline, Mixed candidate. Runtime and unresolved stacks appear separately. Symbol-based attribution leaves ambiguous samples unclassified. AES, record and copy details are subsets or cross-cutting views of these same samples.

- **Relay** — 18.4% / 0.690 · 20.0% / 0.750 · 22.1% / 0.850 · 16.6% / 0.640
- **Carrier** — 30.1% / 1.130 · 29.6% / 1.110 · 30.4% / 1.170 · 35.5% / 1.370
- **TLS** — 28.3% / 1.060 · 31.5% / 1.180 · 25.7% / 0.990 · 23.8% / 0.920
- **WebSocket** — 9.9% / 0.370 · 9.9% / 0.370 · 8.3% / 0.320 · 8.0% / 0.310
- **smux** — 2.7% / 0.100 · 2.1% / 0.080 · 3.1% / 0.120 · 3.9% / 0.150
- **Shared runtime** — 9.6% / 0.360 · 6.1% / 0.230 · 8.3% / 0.320 · 9.1% / 0.350
- **Unclassified** — 1.1% / 0.040 · 0.8% / 0.030 · 2.1% / 0.080 · 3.1% / 0.120
- **Profiler** — 0.0% / 0.000 · 0.0% / 0.000 · 0.0% / 0.000 · 0.0% / 0.000

Candidate Carrier read/write syscall stacks accounted for 0.170 / 0.920 CPU-s/GiB in Bulk and 0.310 / 1.050 in Mixed. The Carrier totals also include 0.020 and 0.010 CPU-s/GiB in its user-space adapter. WebSocket frame write/read samples accounted for 0.120 / 0.050 CPU-s/GiB in Bulk and 0.090 / 0.020 in Mixed. NextReader accounted for 0.020 CPU-s/GiB in each workload. The sampling pass did not resolve separate NextWriter CPU. System call attribution comes from user-space stacks at the syscall boundary. It does not resolve kernel functions.

Sampled allocation objects/GiB and allocated MiB/GiB in the same order. A zero means the sampling pass did not observe a matching allocation. The independent clean totals above are the exact process deltas. Per-component sampling and clean totals use different runs and can differ.

- **Relay** — 0 / 0.00 MiB · 0 / 0.00 MiB · 49 / 0.19 MiB · 49 / 0.19 MiB
- **Carrier** — 0 / 0.00 MiB · 228 / 0.06 MiB · 228 / 0.06 MiB · 0 / 0.00 MiB
- **TLS** — 47,817 / 1.37 MiB · 62,822 / 1.33 MiB · 46,432 / 1.08 MiB · 57,348 / 1.19 MiB
- **WebSocket** — 105,170 / 4.10 MiB · 125,652 / 4.52 MiB · 86,046 / 3.48 MiB · 72,395 / 3.81 MiB
- **smux** — 115,369 / 10.73 MiB · 130,123 / 11.32 MiB · 131,091 / 12.23 MiB · 135,252 / 12.81 MiB
- **Shared runtime** — 0 / 0.00 MiB · 0 / 0.00 MiB · 0 / 0.00 MiB · 0 / 0.00 MiB
- **Unclassified** — 0 / 0.00 MiB · 0 / 0.00 MiB · 22,899 / 0.88 MiB · 12,706 / 1.06 MiB
- **Profiler** — 1,776 / 2.80 MiB · 2,728 / 2.99 MiB · 460 / 3.09 MiB · 2,301 / 3.06 MiB

In the candidate samples Gorilla NextWriter accounted for 45,072 / 40,972 objects/GiB and 2.06 / 1.88 MiB/GiB in Bulk / Mixed. Its pool-return path, endMessage, accounted for 43,698 / 27,308 objects/GiB and 1.00 / 0.63 MiB/GiB. NextReader sampled 32,770 objects/GiB in Bulk and had no matching allocation sample in Mixed. The site estimates use a 64 KiB memory profile rate, so small-object counts vary across passes.

## TLS, masking and data copies

Captured ServerHello messages on all four trace cases selected TLS 1.3 and TLS_AES_128_GCM_SHA256. Candidate AES-GCM encrypt/decrypt CPU seconds per GiB were 0.500 / 0.530 in Bulk and 0.450 / 0.340 in Mixed. TLS record write/read CPU excluding those AES leaves was 0.070 / 0.040 in Bulk and 0.080 / 0.030 in Mixed. Masking consumed 0.180 / 0.180 CPU seconds/GiB in Bulk / Mixed.

Recognized complete TLS records covered 100.00% / 100.00% of candidate Carrier write bytes. The observed TLS 1.3 application-record bytes, less the 22-byte per-record expansion, imply 1.0005 / 1.0010 GiB of plaintext staged into TLS records per verified GiB in Bulk / Mixed. The numerator includes encrypted framing and control plaintext.

A source-derived lower bound for bulk application payload is approximately four user-space byte copies across both peers per byte delivered. The steps are Gorilla write staging, TLS 1.3 record staging, the decrypted TLS buffer read, and smux receive ring to Relay. Extra conditional Gorilla/bufio buffering and buffer growth can increase this count. These extra bytes and copies inside the kernel were not counted. Masking and encryption are transformations. Actual sampled memmove/slicecopy CPU was 0.260 / 0.240 CPU seconds/GiB. A CPU sample does not expose memcpy byte length.

- **consumeFront** — 0.030 / 0.080 sampled CPU seconds/GiB in Bulk / Mixed
- **bufio.(*Reader).Read** — 0.050 / 0.020 sampled CPU seconds/GiB in Bulk / Mixed
- **bytes.(*Reader).Read** — 0.020 / 0.000 sampled CPU seconds/GiB in Bulk / Mixed
- **halfConn).encrypt** — 0.050 / 0.050 sampled CPU seconds/GiB in Bulk / Mixed
- **messageWriter).Write** — 0.100 / 0.080 sampled CPU seconds/GiB in Bulk / Mixed
- **bytes.(*Buffer).grow** — 0.000 / 0.000 sampled CPU seconds/GiB in Bulk / Mixed

Key implementation sites

- Relay uses `copyBuffered` and `writeAll` in [tcp_handler.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/internal/utils/handlers/tcp_handler.go#L205). The receive ring copy is [stream.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/third_party/smux/stream.go#L175). Smux dispatch and shaping are [session.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/third_party/smux/session.go#L455) and [shaper.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/third_party/smux/shaper.go#L58).
- Carrier I/O passes through `muxSocket.Read` and `muxSocket.Write`. WebSocket writes also use `streamDeadlineConn.Write`. The Upgrade adapter returns the borrowed bufio buffer once any prefetched bytes drain. [mux_socket.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/internal/utils/network/mux_socket.go#L90), [ws_deadline.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/internal/utils/network/ws_deadline.go#L109), [ws_upgrade_stream.go](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/internal/utils/network/ws_upgrade_stream.go#L44)
- Server TLS record preparation and receive handling live in [Go crypto/tls conn.go](https://github.com/golang/go/blob/go1.26.11/src/crypto/tls/conn.go#L479). Client equivalents are in [uTLS conn.go](https://github.com/refraction-networking/utls/blob/v1.8.2/conn.go#L483). The allocation profiles show `readFromUntil` and `UConn.Write`.
- [webSocketStream.WriteBuffers](https://github.com/dr-hoseyn/BackPack/blob/4c3cf4e3/internal/utils/network/ws_stream.go#L200) feeds Gorilla. In [Gorilla conn.go](https://github.com/gorilla/websocket/blob/d67f41855da4/conn.go#L481), `beginMessage` acquires the pooled backing buffer, `NextWriter` creates a writer, `messageWriter.Write` copies payload, `flushFrame` builds and masks the frame, `endMessage` returns the pooled buffer, and `NextReader` allocates a per-message reader. BackPack already avoids a separate smux staging copy for vectored writes.

## Carrier syscall counts and sizes

Successful syscalls/GiB, EAGAIN/GiB, short-positive operations counted in the trace and traced seconds/GiB, summed across both peers. A positive read smaller than the requested buffer is common on TCP. The elapsed time includes possible tracer and scheduling overhead. CPU time is captured in a separate pass.

- **Bulk baseline read** — 39,376 / 10,176 / 1,274 / 3.528
- **Bulk baseline write** — 70,160 / 0 / 0 / 5.678
- **Bulk candidate read** — 40,608 / 11,184 / 1,466 / 3.758
- **Bulk candidate write** — 70,128 / 0 / 0 / 5.531
- **Mixed baseline read** — 63,730 / 34,063 / 2,733 / 6.374
- **Mixed baseline write** — 107,463 / 0 / 0 / 8.662
- **Mixed candidate read** — 63,474 / 32,368 / 2,715 / 6.267
- **Mixed candidate write** — 107,271 / 0 / 0 / 8.222

Carrier read p50/p90/p99 bytes. Bulk client 32,808 / 40,960 / 40,960, server 32,812 / 40,960 / 40,960. Mixed client 16,406 / 32,970 / 49,152, server 16,406 / 33,144 / 40,960.

Carrier write p50/p90/p99 bytes. Bulk client 16,406 / 16,406 / 16,406, server 16,402 / 16,406 / 16,406. Mixed client 16,406 / 16,406 / 16,406, server 16,402 / 16,406 / 16,406.

Candidate Carrier writes of at most 512 bytes accounted for 221 of 4,383 (5.0%) in Bulk and 2,573 of 6,711 (38.3%) in Mixed.

Each size bucket lists baseline read/write and candidate read/write, in operations.

### Bulk

- 1-128 B — 23 / 33 / 17 / 31
- 129-512 B — 48 / 198 / 73 / 190
- 513-1024 B — 0 / 0 / 0 / 0
- 1025-4096 B — 4 / 7 / 3 / 0
- 4097-8192 B — 7 / 51 / 11 / 57
- 8193-16384 B — 91 / 58 / 83 / 75
- 16385-16406 B — 553 / 4,038 / 671 / 4,030
- 16407-32768 B — 290 / 0 / 309 / 0
- 32769-65536 B — 1,445 / 0 / 1,371 / 0
- 65537+ B — 0 / 0 / 0 / 0

### Mixed

- 1-128 B — 1,511 / 2,371 / 1,390 / 2,359
- 129-512 B — 184 / 213 / 274 / 214
- 513-1024 B — 2 / 0 / 3 / 0
- 1025-4096 B — 1 / 0 / 1 / 0
- 4097-8192 B — 4 / 27 / 2 / 42
- 8193-16384 B — 70 / 59 / 69 / 42
- 16385-16406 B — 390 / 4,053 / 430 / 4,054
- 16407-32768 B — 311 / 0 / 313 / 0
- 32769-65536 B — 1,514 / 0 / 1,489 / 0
- 65537+ B — 0 / 0 / 0 / 0

Relay endpoint cross-check. Each row gives successful reads/writes per GiB at the entry, then at the backend.

- **Bulk baseline** — 10,240 / 18,432 · 10,640 / 18,432
- **Bulk candidate** — 10,240 / 13,792 · 11,040 / 12,656
- **Mixed baseline** — 18,414 / 26,598 · 19,069 / 26,598
- **Mixed candidate** — 18,414 / 21,579 · 18,734 / 19,885

## Ranked opportunities

Benefit ranges are planning estimates, grounded in observed costs and conditioned on a successful prototype.

1. **Synchronous binary WebSocket writer.** Gorilla NextWriter accounted for an estimated 45,072 / 40,972 objects/GiB in Bulk / Mixed. Reader-handle, endMessage and masking costs are separate. Planning estimate 25–45k fewer allocations/GiB and roughly 1–2 MiB less allocation churn/GiB. CPU savings need measurement. Medium. A public NextWriter handle can outlive a call. A synchronous operation in Gorilla should be tested for stack allocation before deciding how to integrate it. It must keep the current framing, masking RNG, failure semantics and pooled-buffer ownership. Compare allocations on real TLS for both roles and require unchanged frames, byte order, short-write handling, FIN and mixed p99.

2. **Typed smux shaper operations.** shaperHeap.Pop, shaperQueue.Push and container/list.(*List).insertValue appear among the largest sampled allocation sites. Planning estimate 40–85k objects and 2–4 MiB/GiB if queue boxing is removed while maintaining the same queue structure and ordering. Medium to high. Changes in enqueue or pop behavior can alter fairness, deadline behavior and completion on close. Benchmark v1/v2 concurrently, compare scheduling order and urgent control progress, and test partial writes, cancellation and carrier loss.

3. **Fuse the client-side WebSocket staging copy and masking pass.** Masking used 0.180 / 0.180 CPU-s/GiB in Bulk / Mixed across both roles. Planning estimate 0.02–0.05 CPU-s/GiB if one transmit-side pass is fused. The mandatory transfer into the staging buffer remains. Medium to high. Key freshness, mask offset across vectors, input immutability and short-write behavior are wire-sensitive. Use RFC 6455 mask vectors and the actual Go TLS path, then run race tests and compare CPU/GiB and mixed p99 with byte verification.

4. **Remove the small temporary uTLS read helper allocation.** Client uTLS readFromUntil showed 24,580 / 27,309 sampled objects/GiB in Bulk / Mixed. This is separate from the TLS plaintext staging copy. Planning estimate 4–8k fewer objects/GiB in Bulk and 8–20k in Mixed. Sample resolution limits the estimate. Medium. Scope the experiment to the upstream uTLS helper and preserve overread, error, timeout and record-boundary behavior. Use split records and prefetched bytes, cross-test supported TLS versions and verify record errors, deadline wakeups and allocation deltas.

5. **Measure ready ciphertext pairs before exploring Carrier writev.** The trace contained 33 of 4,383 Bulk writes and 1,162 of 6,711 Mixed writes as non-overlapping adjacent pairs with a small record and combined plaintext at most 16 KiB. Queue readiness remains unmeasured. Planning range 0–10% fewer Mixed Carrier writes. The observed size-only ceiling for this pair rule is about 1% in Bulk and about 17% in Mixed. High risk because TLS currently writes records synchronously. A transport shim must preserve completion on error, ownership, order and immediate standalone writes. Prove readiness at the actual TLS writer, then count successful syscalls on real sockets and compare p99 under backpressure, RTT and resets.

**Exactly one next implementation PR** — prototype a synchronous binary WebSocket writer for the WSSMux vectored send path and confirm that the writer remains on the stack. The placement depends on the Gorilla integration and should avoid duplicating its frame parser or encoder. Limit it to writer-handle allocation and preserve the existing pool, RFC 6455 frames, masking and TLS/pacing policies. Compare against this fixture and require byte-verified Bulk/Mixed, unchanged syscall counts unless explained, and no meaningful p99 or live-memory regression.

## Reproduce

```bash
bash tools/wssmuxprofile/run.sh ./carrier-study-results
python3 tools/wssmuxprofile/report.py ./carrier-study-results > study.json
go tool pprof -top carrier-study-results/profile-bulk-head-1/server-cpu-tls.pb.gz
go tool pprof -top -sample_index=alloc_objects carrier-study-results/alloc-mixed-head-1/client-alloc-websocket.pb.gz
```

The run directory contains `environment.txt`, `revisions.tsv`, per-run `test.log` and `run.json`, per-process strace and pprof files, ServerHello captures, and the two JSON summaries. The CPU, allocation and trace passes use one run per revision and workload. The fixture runs over loopback on a single Linux host. It measures neither WAN p99 nor exact aggregate copy bytes. See the run for all five clean pairs and separate component profiles. [GitHub Actions evidence](https://github.com/dr-hoseyn/BackPack/actions/runs/47824302825)
