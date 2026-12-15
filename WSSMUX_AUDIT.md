# WSSMux engineering audit

**CONDITIONALLY READY for a low-RTT canary.** In the opt-in LAN profile the short eight-stream regression reproduced when switching to smaller shared windows. Changing the update cadence alone did not consistently recover it. The slower revision performed a full sender handoff for each 32,752-byte fragment and typically submitted two encrypted records per large WebSocket message. The Windows CPU profile attributed 29.05% of samples cumulatively to WSASend. That is one contributor. Scheduling, buffer sizes and host load also varied in importance.

The update keeps the prior receive-credit policy. Two consecutive pieces already present in one large Write can share one admission and one WebSocket message. The same smux peer consumes the original PSH headers and lengths. Staging is bounded by the current message. Cancellation, FIN and progress accounting remain per stream. An unrelated pending reverse SYN stays private, including on the paired path. The sender retains copies until completion and reports only payload bytes on partial writes.

In 12 balanced three-version trials, eight-stream bulk goodput rose from 581 to 803 MiB/s relative to the preceding revision and CPU fell 13.1%. In 10 independent longer trials it rose from 611 to 761 MiB/s and CPU fell 13.1%. See [results](WSSMUX_BENCHMARKS.md), [implementation and rollback](WSSMUX_OPTIMIZATIONS.md) and [remaining risks](WSSMUX_REMAINING_ISSUES.md). Short-burst memory use and some median probe latencies increased.

## Historical assessment of the shared-window change

**CONDITIONALLY READY for a limited trial.** On the previous opt-in LAN profile, streams sharing one carrier could each advertise up to 512 KiB, even for a one-byte announcement. The initial v2 allowance is already 256 KiB. Repeating the grant added work on short exchanges. Shared bulk senders could also get further ahead of small replies. A controlled window sweep and the subsequent paired tests support reducing that head start. They do not identify a unique cause of every latency spike.

The updated profile keeps 256 KiB for shared streams until an update finds one registered stream. The count includes idle streams. A growth decision stays valid when a sibling arrives later. Already granted credit is never withdrawn. The ordinary first-read policy, previous abandoned-open fix, scheduler and wire format remain in place. See [current measurements](WSSMUX_BENCHMARKS.md), [implementation](WSSMUX_OPTIMIZATIONS.md) and [release conditions](WSSMUX_REMAINING_ISSUES.md).

Across 12 previous-versus-current LAN pairs, sustained four-way probe p99 moved from 4.20 to 2.99 ms and Jain fairness from 0.974 to 1.000 rounded. Churn CPU/GiB fell 25.9%. Bulk-only eight-way rate fell 4.4% and sustained four-way CPU/GiB rose 2.4%. No general WAN recommendation follows from these local tests.

## Previous fixed-window LAN assessment

**CONDITIONALLY READY for a targeted canary.** The new, optional low-RTT mode improved single-stream bulk throughput in 14 of 15 alternating Windows loopback pairs. Median sustained mixed goodput rose from 672 to 737 MiB/s and probe p99 fell from 6.30 to 3.60 ms. Small-message and churn regressions, reduced fairness and the 512 KiB stream limit rule out general enablement. See the [measurements](WSSMUX_BENCHMARKS.md) and [operating limits](WSSMUX_REMAINING_ISSUES.md).

## Additional data path

With `BP_WSSMUX_FAST_LAN=1`, the [listener](internal/server/transport/wsmux.go) and [dialer](internal/utils/network/ws_dialer.go) install an existing encrypted-record writer below TLS. [Negotiation](internal/utils/network/mux_socket.go) activates gathering only for ordinary framed v2 sends without batch mode. [The message writer](internal/utils/network/ws_stream.go) opens and drains a gathering interval within one large message. [The record wrapper](internal/utils/network/hybrid_io.go) copies staged ciphertext because TLS can reuse it immediately. TCP vector writes preserve byte order and are synchronous. Any deferred failure is terminal before delivery is reported. No application write waits for a new message. The per-carrier receive limit is copied and capped locally. Both sides retain the existing smux credit protocol.

## Previous release assessment

**Decision — CONDITIONALLY READY for a staged canary.** The framed reverse path now cancels an unannounced open without exposing it to a peer. Both protocol versions passed the new interleaving test. In the injected guest each of 58 target EOFs corresponded to an abandoned open. With the fix, 49 such cancellations produced zero target errors. The earlier untraced events cannot be attributed individually.

On Windows the slowest interactive exchanges spent most of their time waiting for the sender and for the application writer to resume. A cooperative scheduler turn after eight successful large shared-carrier writes improved short and sustained p99. Sustained CPU/GiB rose and bulk capacity varied. See [final measurements](WSSMUX_BENCHMARKS.md) and [release conditions](WSSMUX_REMAINING_ISSUES.md). The explicit scheduling change is Windows-only. No WAN gain is established.

## Review boundary

The clean [main snapshot](https://github.com/dr-hoseyn/BackPack/tree/633e332b02f69c87ac319fb149c201aa7f729673) includes the TCP I/O work in #318 and the merge of #317. The latter also contains a separate experimental transport. All workloads here select ordinary WSSMux over TCP. The measurements below predate the submission of this pull request.

At inspection, [#319](https://github.com/dr-hoseyn/BackPack/pull/319) added mask-boundary tests and a mixed-frame benchmark only. [#320](https://github.com/dr-hoseyn/BackPack/pull/320) proposed the retransmission guard. Its exact head `9ef2e75d` was tested independently. The older [record study](tools/wssmuxprofile/REPORT.md), [batch experiment](tools/wssmuxbatch/README.md), [resource notes](docs/wssmux-resources.md), transport microbenchmarks and Linux WAN fixtures informed the test design. Their numbers describe other revisions and were excluded from the comparison.

## Dependency map

```text
client poolMaintainer → reserveTunnelDial → authenticated WS upgrade
                                            ↓ version / binary / admission
server tunnelHTTPServer → reserve slot → watched smux session → confirm
                                            ↓ pooledMuxSession
entry TCP → muxLocalQueue → carrier ranking → muxSession → SYN + target
    ↕ TCPConnectionHandler                              ↕ OpenStream
    adaptive relay ↔ smux Stream ↔ session shaper + one sender
                                      ↕ muxVectorSocket / progress
                                      ↕ webSocketStream / binary frames
                                      ↕ streamDeadlineConn / TLS
                                      ↕ TCP socket / Linux queue tuner
                                      ↕ TLS / WebSocket / peer recvLoop
                          client AcceptStream → target dial → backend TCP
                                   ↖ reverse relay and v2 credit updates
wire error → watched socket → CloseAsync → close streams + wire → release slot
```

The reverse server opens streams over a connection established by the client. The directions of TCP dialing and stream creation differ. The authenticated control connection manages capacity separately.

## Ranked findings

| Priority | Finding | Evidence and disposition |
|---|---|---|
| P1 | Recovery could select a new 64 KiB send threshold on a fast path. Two state-only cases also affected the 256 KiB receiver rule. | Reproduced on main. #320 fixed three of five wide-window cases. The candidate passed all five and the receiver sequences. |
| P1 | Losing a carrier terminates its active streams. A partly delivered reply cannot be safely replayed by the mux. | Both protocol versions reported interruption in Linux tests. A sibling continued delivering verified traffic through a paced carrier cut. Keep retry decisions with the application. |
| P1 | Tail latency and fairness under prolonged shared-carrier pressure remain release risks. | All streams on one carrier share one ordered TCP byte stream. Carrier selection affects future assignments. It cannot move established streams or bypass TCP retransmission ordering. |
| P2 | Unused v2 writer notifications cost a channel per stream endpoint. | The baseline allocation profile identified stream construction. Deferring the channel until credit runs out saved 112 B and one allocation in the constructor benchmark. |
| P2 | The vector path still copies payloads. Per-frame TLS and masking work remains. | The synchronous WebSocket writer avoided a writer allocation. Its message writer still consumes the vectors into a framing buffer. Keep the existing default. |
| P2 | Buffer and deadline retention grow with open streams. | Six idle windows test short-term stability. Idle relay buffers, stream deadlines and pooled receive storage have different lifetimes. A long soak remains necessary. |

## Correctness review

### Admission, cancellation and ownership

- [Server transport](internal/server/transport/wsmux.go) reserves a slot before upgrading. An unsuccessful handoff releases the reservation in the handler. A successfully started session transfers ownership to the wire-close callback. The confirmation gate holds writes until an admission decision. Releasing on logical shutdown would permit overlapping replacement sockets while a close blocks.
- [Client transport](internal/client/transport/wsmux.go) distinguishes pending dials, admitted sessions and the pool floor. Generation cancellation and slot-release notifications drive repairs. [Queue ranking](internal/server/transport/mux_local_queue.go) considers readiness, eligibility, receive pressure, recent bidirectional bulk activity and sampled path pressure. It revalidates the choice. Open-stream count alone is a poor proxy for current traffic.
- [Watched sockets](internal/utils/network/mux_socket.go) remember failures before session registration and publish failure under a mutex. The close call runs outside that lock. The single sender owns deadline caching and backlog sampling. [Deadline handling](internal/utils/network/ws_deadline.go) preserves the tighter stream/frame deadline and interrupts the raw connection during TLS shutdown. The sampler adds no idle goroutine.
- [smux session](third_party/smux/session.go) separates logical close, wire close and queue drain. Admission is synchronized with teardown. Queued data is copied into owned storage before returning to a caller that can time out. The sender clears the payload vector, releases its storage and publishes a result. An abandoned result channel must not be put back into the pool while a pending sender can still use it.
- [smux stream](third_party/smux/stream.go) serializes v2 write reservations. The writer publishes its lazy channel using an atomic flag, then checks the window again before sleeping. An early update is seen through the counter reload. A later update can signal the channel. Deadline changes follow the same wakeup path. Stream shutdown and explicit abort have separate signals. The new test exercises both publication orders and expiration.
- [Relay](internal/utils/handlers/tcp_handler.go) runs one copy in the caller and one in a goroutine. Directional EOF propagates through half-close on supporting endpoints. Both copies are joined before quota release. A completed peer reply may drain on local TCP after carrier shutdown. Owner cancellation bounds that drain. The optional idle guard remains disabled by default, so a half-closed user can hold resources indefinitely if the other direction stays silent.

### Frames, pressure and copying

[Negotiation](internal/utils/network/wsmux.go) preserves the static fallback for peers without offers. Auto prefers v1 when both allow it. Incompatible explicit versions fail at setup. Binary framing requires the negotiated subprotocol. Legacy raw fallback, command values, headers, masks, FIN, window credits and public APIs are unchanged.

[WebSocket framing](internal/utils/network/ws_stream.go) copies the eight-byte deferred SYN on the reverse announcement path. Only that path assumes an immediate following target. Read and write locks protect separate message state. A bad frame is terminal. [Gorilla](third_party/websocket/binary_buffers.go) consumes vectors synchronously. A failed flush can have accepted payload bytes without remote delivery. Socket wrappers treat short success as an error and only report progress on complete writes. Neither a byte count nor a queued FIN proves peer delivery.

With the default frame setting, the secure sender trims 32,768 to 32,752 payload bytes, leaving space for the smux header and masked frame header across two 16 KiB TLS records. Initial dynamic TLS record sizing, partial reads and joined announcements can change the observed count. The current vector path avoids a large contiguous smux staging buffer. It still pays for queue ownership, framing, masking in the client direction and encryption. Reusing the caller's payload after a timeout would sacrifice safety.

[Relay budgets](internal/utils/handlers/muxrelaybuf.go) bound enlarged buffers to 2 MiB per physical session and 32 MiB process-wide. The initial 2 KiB per direction, TLS buffers, kernel queues and receive storage are additional. Pooled buffers can survive a quiet interval. v1 shares receive pressure across the session. v2 adds per-stream credit, but still shares session capacity and the sender. A blocked data frame can delay later traffic even with control reads enabled.

### Linux recovery

[Pressure estimation](internal/utils/network/mux_pressure_linux.go) uses RTT inflation, queued bytes and a delivery rate capped by advertised window over RTT. A retry with bytes outstanding produces a one-second signal for scheduling. That signal remains useful to keep new users away from stalled carriers. It was being reused as evidence of a slow link.

[Backlog tuning](internal/utils/network/wssmux_backlog_linux.go) samples at write boundaries at most every 100 ms. It honors an existing effective threshold at or below 256 KiB. Zero means the namespace default, which is read once. No sample is taken on an idle carrier. A wide-window queue of at least 64 KiB with estimated delay of at least 100 ms can enter 64 KiB mode. An existing limit has a 50 ms hold threshold. Narrow windows require two qualifying intervals, at least 50 ms of receiver limitation, at least half the busy time and slow ACK progress. One transient narrow interval did not engage the limit.

The fix vetoes new slow-link entry and breaks a receiver-pressure streak on active loss, outstanding retransmission, retry, Recovery or Loss. Historical totals, Disorder and CWR alone do not veto. A previously active 64 KiB limit can persist through recovery while delay stays high. The code only records a changed threshold after a successful setsockopt. These decisions do not alter cwnd or guarantee the size of the kernel send queue.

No lock-order inversion, quota leak or payload corruption was demonstrated in the exercised paths. Passing sampled schedules cannot establish absence of concurrency failures. See [measurements and failures](WSSMUX_BENCHMARKS.md) and [release conditions](WSSMUX_REMAINING_ISSUES.md).
