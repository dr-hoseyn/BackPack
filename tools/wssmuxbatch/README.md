# WSSMux write batching experiment

Run `bash tools/wssmuxbatch/run.sh <output-directory>` from a committed checkout on Linux with Go, Python 3 and strace. The script applies the patch to a copy of the smux v1.5.60 source selected by that checkout, including any BackPack changes in the local module. It compares batching off and on in the same experimental binary.

Batching is limited to already queued data frames after the first 1 KiB sent on a stream. The sender retains shaper order, sends groups of two to eight frames, and caps each group at 4 KiB. Only binary WebSocket carriers opt in. The first 1 KiB, large frames and control frames use the single-frame path.

Six alternating pairs cover 64 active streams on one carrier, 4,096 fresh exchanges, and a 200 Mbit/s offered bulk workload with 64 concurrent probe streams on the same carrier. Mixed candidate runs require a recorded group during the bulk window. Separate checks verify traffic on all 8, 32 and 64 active carriers, half-close, and recovery after a cut at a grouped write. Smux tests cover partial and failed writes, per-request byte counts, and pending-request completion after a short write.

The paired logs include process user and system CPU time and Go allocation counts and bytes. Diagnostic runs sample every 16th smux request. Queue time covers admission and shaper scheduling, write time covers the transport call, and response time ends when the caller receives its local result. These are per-stage p99s, so do not sum them to estimate end-to-end p99. The copy counters measure explicit BackPack WebSocket staging copies and copied bytes. The separate CPU profiles include TLS stacks, cryptographic functions and sampled memory moves. Process-wide write and send syscall counts come from separate traced runs.
