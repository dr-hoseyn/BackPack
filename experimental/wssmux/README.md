# WSSMux in BackPack

The standard Linux amd64 and arm64 Makefile builds include the Rust engine. Existing reverse TCP TOML configurations use it by default when supported. Keep `transport = "wssmux"` on both ends. The Go launcher still handles configuration, reload, process supervision and management. The Rust worker runs the TLS, WebSocket, smux and forwarding paths. The data framing is unchanged. The two endpoints can be upgraded independently.

On the authenticated WSS control connection, current managed peers negotiate `X-Backpack-Control-Heartbeat: 3` during the upgrade. The server sends a heartbeat at least every three seconds and the client echoes it. Either end times out after 12 seconds of control silence. This detects a stalled path even when TCP stays open. Reconnection also depends on the configured retry interval and network availability. When the header is absent the Rust client keeps its 100-second timeout for older servers, and the Rust server retains its 10-second heartbeat and 30-second timeout.

Managed peers negotiate `X-Backpack-Mux-Reset: 1` on framed WSS data connections. When both sides opt in, an empty smux PUSH identifies a stream abort. It discards unread bytes on that stream and wakes its waiters without shutting down the carrier. A normal half-close still uses FIN. With an older peer, the stream uses FIN for either outcome and a backend failure can look like EOF.

For supervised TCP streams, a normal remote half-close delivers the remaining response followed by EOF. If a managed user is rejected or cannot obtain a carrier within three seconds, the server requests a TCP reset. If the relay is cancelled before receiving the stream FIN, the surviving worker requests a TCP reset so applications that read until EOF can detect a truncated reply.

The Rust server counts pending users against the stream capacity of each requested carrier. It retries unanswered requests after one second while a user is still waiting. The server can release spare WSSMux connections after a burst. Both peers must negotiate idle retirement and the client pool size. The server checks every five seconds and closes excess carriers after at least 60 seconds with no assigned users. A connected user keeps its carrier even if it sends no data. Run `python3 -B experimental/wssmux/interop/retirement.py ./backpack` on Linux to check expansion, retirement and reuse.

### Concurrent traffic on lossy links

With negotiated data heartbeats and idle retirement, a new user arriving while all healthy carriers are busy can trigger a background request for another TCP connection. The current user proceeds immediately on the selected healthy carrier. This lets later users avoid waiting for retransmissions on that same TCP connection. Background growth stops at eight carriers or the configured session limits, whichever comes first. The configured pool floor, normal capacity requests and recovery from stalled carriers still apply.

When both Rust workers negotiate data heartbeats, the server can send the stream SYN and a short target prelude in one WebSocket message. Up to 512 bytes including the target, optional PROXY header and immediately available user data fit in the first compact PUSH. Server-first protocols proceed without waiting for user data. Existing streams stay on their original carrier.

On Linux, each Rust worker checks the allowed and available TCP congestion control lists when upgrading a framed WSS data connection with a negotiated four-second heartbeat. If both lists include `bbr` and the socket uses `cubic`, the worker tries BBR on that socket to improve throughput on lossy paths. Missing procfs entries or rejected socket options leave the connection usable with its original policy. Control, probe, legacy and application sockets keep their existing settings. No system default or persistent configuration is changed. Higher throughput can increase queueing delay on a saturated link.

### Idle memory

Managed peers also negotiate `X-Backpack-Mux-Heartbeat: 4` separately on each framed WSS data connection. Both ends send a smux keepalive every four seconds. After 12 seconds without an incoming frame, sampled at four-second intervals, the affected carrier normally expires in 12 to 16 seconds. Local receive backpressure suspends expiry. Streams on that carrier must reconnect. Other carriers remain available. Without mutual support, data keepalives retain the 20-second interval and 40-second silence threshold.

With that heartbeat, a full quiet interval triggers a second check one second later. After 5 to 9 seconds of silence the server prefers other carriers for new streams. Receive backpressure also lowers priority at the next sample. If the alternatives are full the server may still use the affected carrier. Existing streams stay on their original carrier.

A stalled receiver reports the problem over the return path using the four ID bytes `SLOW` in a smux NOP. The next ordinary NOP clears this hint. The hint affects only new stream placement, never the expiry deadline. Only framed WSS carriers with the negotiated four-second heartbeat use this signal. Older peers ignore the NOP ID, so a one-way failure can still go unnoticed until the peer closes the connection.

Fresh Rust data carriers allocate their large WebSocket write buffers and fragmented smux payload buffers on demand. A carrier with no streams for an entire 20-second sampling interval drops its cached send and receive buffers at the next sample. That normally takes 20 to 40 seconds after the last stream closes. This does not close the carrier or change the 12-second control timeout. Allocator reuse can keep memory resident after the buffers are dropped.

## Build the integrated executable

From the repository root, install the Go toolchain specified in go.mod, rustup and Zig 0.15.2 on PATH. The workspace pins the Rust toolchain. The build uses Zig for musl C dependencies and rust-lld for the final worker. It embeds the worker into a single executable. No Rust toolchain or separate worker installation is needed on the target machine.

```sh
(cd experimental/wssmux && rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl)
make build
python3 -B experimental/wssmux/interop/backpack.py ./backpack
./backpack -c /path/to/tunnel.toml
```

The Python check starts disposable loopback tunnels with normal TOML configurations. It checks wrong-token rejection, TCP payloads, recovery after server replacement and mixed Go/Rust peers, including UDP from a Go server. Run in an isolated Linux test environment.

### Selection and rollback

At info level the process logs `wssmux engine=rust` or `wssmux engine=go` with a reason. Set `BP_WSSMUX_ENGINE=go` on either endpoint and restart it to use the previous engine. A plain `go build .` remains a Go-only build, as do the other release architectures. The Go reference constructors used by the standalone comparison fixtures also remain Go.

The managed Rust client supports ordered address failover. For example, set `remote_addr = "primary.example:443"` and `fallback_addrs = ["backup.example:443"]` under [client]. The Go supervisor starts with the primary and advances cyclically after a failed authenticated probe or worker exit, waiting the configured retry interval between attempts. It authenticates and pins the selected peer afresh before starting each Rust worker. A healthy backup stays active until disconnection or restart. Existing streams do not migrate.

Managed Rust clients also support these TOML options:

- `wssmux_routes` overrides `edge_ip` and `server_name` independently for each endpoint. Control, probes and data use the corresponding route identity.
- `load_balance = true` spreads new data connections round-robin across authenticated routes to the same hub. Existing streams stay on their carriers.
- `health_failover = true` takes precedence over spreading. The supervisor uses the existing authenticated Go health scorer every five seconds. Rust prefers the selected route for new data connections and tries alternatives on failure. The control socket stays on its current route until it disconnects.

The supervisor refreshes alternate peer addresses and pins every 15 seconds and on a health switch. Each refresh has a shared two-second budget with up to four concurrent probes. Unverified alternatives are omitted until the next successful refresh.

Run `python3 -B experimental/wssmux/interop/routing.py ./backpack --rounds 5` and repeat with `--go-first` to compare clients on loopback. The Rust hub stays fixed. Each sample measures one 8 MiB echoed transfer and median RTT over 80 small echoes. The Python relays add overhead. These values do not predict WAN throughput.

The Rust path covers ordinary reverse TCP, mux auto/v1/v2, explicit or generated server certificates, edge IP and server name, port ranges, PROXY v2, half-close, frame and window sizes, session caps and connection limits. A server forwarding UDP uses Go. The supervised Rust client accepts the existing UDP target format from that server. Advanced transport options including MPTCP, ACME, transport fallback chains, legacy-server authentication, aggressive pool growth, bandwidth shaping, socket pinning, sniffer, custom outbound interfaces and proxies retain Go. Wildcard listeners use Go when the default IPv6 socket cannot also accept IPv4. Clients using simple authentication or `wss_ca_file` use Go to preserve system trust. Other protocols retain their existing dispatch.

A managed client follows the reverse tunnel's authenticated server-selected target policy. The standalone client still requires W7_ALLOW. For default token-bound connections without an explicit CA, the launcher first authenticates a WSSMux probe with the existing exporter proof. It pins the resulting leaf for the worker generation. Rust checks the TLS handshake signature, exact pin and exporter proof. Reconnection repeats the authenticated probe. Go adds the configured PEM certificates to the system roots and verifies the server name. The worker receives secrets through a private pipe. Failure of an authentication check does not switch engines or disable verification.

### Operational limits

The launcher executes a sealed anonymous file via Linux memfd and /proc/self/fd. A kernel that cannot create or seal it keeps Go. An execution denial is logged as a worker startup failure. The worker exits on supervisor pipe closure. Limits are 256 expanded mappings, 1,024 carriers and 65,536 concurrent users. A zero Go connection limit selects the worker cap. The default client ceiling is 32 times the configured pool, capped at 1,024. The Rust scheduler, heartbeat, socket tuning and queue policies are engine-specific. The supervisor publishes the authenticated control peer and connection state to the engine socket and metrics snapshots. Control disconnects and worker exits clear the peer. The launcher metrics do not aggregate child CPU, RSS or all per-stream counters. Measure the complete service cgroup when comparing resource use. Review [the earlier lab measurements](BENCHMARKS.md) separately from the integrated runtime.

## Standalone workspace

The protocol crate defines wire formats. The engine owns lifecycle and limits. Transport and websocket implement the TCP, TLS and upgrade paths. The smux crate implements multiplexing, credit and scheduling. The app combines these into a service with bounded relay buffers. See [measurements and limitations](BENCHMARKS.md) for the Air build and alternatives.

## Build and test

Start in this directory. Use Rust 1.100.1, a native C compiler, linker and archiver, Go 1.26.12 for reference peers and Python 3.11 or newer. Generate local test certificates once per checkout. The generator refuses to replace an existing pki directory. Never install this CA in a system trust store or use these keys outside isolated tests.

```sh
go run ./interop/testdata/keygen/main.go
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace -- --test-threads=1
cargo build --locked --release -p wssmux
python -B interop/check.py
```

The Python runner builds the repository Go peer with an overlay, runs 26 loopback combinations and checks admission limits, shutdown, fallback and denial. Test-only Go packages live under testdata so the application build skips them.

To run the 16 Go reference fixture groups and the clean/integrated peer matrix, provide a new output directory and a separate checkout of the base revision. Omit the clean argument for an integrated-only run. Add `--race` on a supported native host. Cross-compilation alone provides no runtime evidence.

```sh
python -B interop/testdata/reference/run.py ../.. /tmp/wssmux-results --clean /path/to/clean-checkout
```

## Run locally

Use the actual target directory if you overrode Cargo's default. Open separate shells in the workspace with the following common environment. This loopback example uses a Python HTTP server as a disposable backend. Set its document root to a new empty directory.

```sh
export W7_HUB=127.0.0.1:19090 W7_NAME=test.local W7_VERSION=2
export W7_TOKEN=public-loopback-only W7_ADMIN=1
export W7_CA=interop/pki/root.der W7_CERT=interop/pki/valid.pem W7_KEY=interop/pki/valid-key.pem
export W7_MAP='127.0.0.1:19091=127.0.0.1:19092' W7_ALLOW=127.0.0.1:19092
```

1. In one shell run `python -m http.server 19092 --bind 127.0.0.1 --directory /path/to/empty-directory`.
2. Start `./target/release/wssmux server` in a second shell.
3. In a third, run `./target/release/wssmux probe` and then `./target/release/wssmux client`.
4. Run `curl --fail http://127.0.0.1:19091/` in another terminal. The forwarded HTTP hop is local plain TCP, the carrier uses verified TLS. To shut down, type `drain` in the server terminal and `stop` in the client terminal. Stop the disposable backend.

### Environment reference

Use a distinct secret and a valid certificate and key for any separate lab. Avoid environment disclosure via process dumps, shell history and logs. Launch under a dedicated account. The admin pipe belongs to a trusted local supervisor. Do not pipe arbitrary network input to it.

| Variable | Meaning |
|---|---|
| W7_HUB, W7_TOKEN | Required literal tunnel IP and port, shared secret of 1â€“4096 printable non-space ASCII bytes |
| W7_CERT, W7_KEY | Server certificate chain and unencrypted private key files. Use PEM or a single DER item per file |
| W7_CA, W7_NAME | Client and probe trust anchors, expected name or IP. Defaults to hub IP for the name |
| W7_MAP | Server rules such as `127.0.0.1:8000=8080`, up to 256 separated by semicolons |
| W7_ALLOW | Client exact target strings separated by semicolons. A single target may contain pipe-separated TCP alternatives. For a dual-stack hostname the resolver's first address family starts immediately. The other starts on failure or after 250 ms, shortened to half the remaining budget when necessary. Authorize the complete string |
| W7_MODE, W7_TLS | Default wss with exporter authentication. simple uses verified TLS without exporter binding. ws is explicit cleartext for an isolated test. TLS accepts both, 12 or 13 |
| W7_VERSION, W7_RAW | auto, 1 or 2. Client RAW=1 requests legacy operation without a binary subprotocol offer. Default 0 |
| W7_POOL, W7_SESSIONS, W7_PER | Floor 1, ceiling 4 carriers (at most 1024), assignment limit 4096 per carrier (at most 65536) |
| W7_DIAL | TCP backend connection budget in seconds, default 10. Sequential alternatives share the remaining time. Each gets at most 3 seconds. With multiple targets the first attempt can end up to 50 ms early (at most 20% of its share) to spread simultaneous retries. A failed member moves to the end of the rotation for 10 seconds. Retries prefer an untried member that previously accepted a connection |
| W7_LIMIT, W7_WORKERS | Process admission 4096 (at most 65536), runtime workers 2 (at most 128) |
| W7_HALF, W7_PROXY | Half-close idle timeout in seconds 0â€“86400, zero disables it. PROXY=1 prepends v2 on the server. Use only with a compatible backend |
| W7_ADMIN | Default 0. With 1 send one local line for status, drain or stop. EOF acts as stop. Drain waits up to five seconds before cancellation |

`status` reports in order users, carriers, streams, buffered bytes, ready and outstanding payload counts, runtime tasks, allocation counters and smux counters. Optional instrumentation is built separately using `cargo build -p wssmux --release --frozen --features profile-alloc`. Keep the two executables separate. The ordinary counters in the optional fields are zero.
