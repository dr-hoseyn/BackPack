# WSSMux Carrier write readiness

The initial reference is BackPack main at `a759598d`. PRs #274, #275 and
#276 are open drafts. The #276 writer uses the existing Gorilla flush
path. It removes a writer object and leaves the point of TLS submission
unchanged.

1. smux `Session.sendLoop` pops one request from the shaper and synchronously
   sends its header and payload. The shaper can already contain other requests.
   The one sender reuses the header and only reports completion after the
   transport returns. Control uses the existing priority and flow control.
2. `muxVectorSocket.WriteBuffers` applies the write deadline and updates
   progress on success. `webSocketStream.WriteBuffers` holds its write mutex.
   Gorilla takes its own per-connection write lock and uses its write-buffer
   pool to frame and mask as needed. Its buffer remains owned until the
   message completes. WSSMux uses uTLS on the client and Go TLS on the server.
3. The TLS output lock covers record encryption, sequence numbers and socket
   writes. `writeRecordLocked` reuses one scratch buffer and synchronously
   writes each record before encrypting the next. Consecutive socket writes
   therefore do not imply simultaneous availability. There is no independent
   ready-ciphertext queue at the Carrier boundary to drain.

Batching smux requests into one WebSocket message can move payload across
WebSocket message and TLS record boundaries. An older study under
`tools/wssmuxbatch` uses that approach. A transparent shim beneath TLS
would need to hold completed records while reporting success to TLS or wait
for an additional write. That changes completion or introduces delay.

A narrower experiment can inspect a full record followed by an already
present small tail in the *same* TLS call. Once dynamic TLS record sizing
has reached its steady state, the two records can keep their existing
sizes. If the record scratch has spare capacity, it can accommodate both
ciphertexts without allocating a new buffer. The socket experiment may
compare a contiguous write and scatter/gather directly. Error accounting,
buffer lifetime, and the lack of a public hook in both TLS implementations
are the principal risks. The experiment must establish benefit before
considering any dependency integration.
