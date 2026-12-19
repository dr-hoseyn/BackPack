# Experimental WSSMux reverse TCP service

This workspace builds an independent Rust server, client and probe. The main BackPack build still uses Go. The Rust executable implements the tested reverse TCP path only. Keep it in an isolated lab while recovery, tail latency and real-network performance remain under review.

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
| W7_HUB, W7_TOKEN | Required literal tunnel IP and port, shared secret of 1–4096 printable non-space ASCII bytes |
| W7_CERT, W7_KEY | Server certificate chain and unencrypted private key files. Use PEM or a single DER item per file |
| W7_CA, W7_NAME | Client and probe trust anchors, expected name or IP. Defaults to hub IP for the name |
| W7_MAP | Server rules such as `127.0.0.1:8000=8080`, up to 256 separated by semicolons |
| W7_ALLOW | Client exact target strings separated by semicolons. A single target may contain pipe-separated TCP alternatives. Authorize the complete string |
| W7_MODE, W7_TLS | Default wss with exporter authentication. simple uses verified TLS without exporter binding. ws is explicit cleartext for an isolated test. TLS accepts both, 12 or 13 |
| W7_VERSION, W7_RAW | auto, 1 or 2. Client RAW=1 requests legacy operation without a binary subprotocol offer. Default 0 |
| W7_POOL, W7_SESSIONS, W7_PER | Floor 1, ceiling 4 carriers (at most 1024), assignment limit 4096 per carrier (at most 65536) |
| W7_LIMIT, W7_WORKERS | Process admission 4096 (at most 65536), runtime workers 2 (at most 128) |
| W7_HALF, W7_PROXY | Half-close idle timeout in seconds 0–86400, zero disables it. PROXY=1 prepends v2 on the server. Use only with a compatible backend |
| W7_ADMIN | Default 0. With 1 send one local line for status, drain or stop. EOF acts as stop. Drain waits up to five seconds before cancellation |

`status` reports in order users, carriers, streams, buffered bytes, ready and outstanding payload counts, runtime tasks, allocation counters and smux counters. Optional instrumentation is built separately using `cargo build -p wssmux --release --frozen --features profile-alloc`. Keep the two executables separate. The ordinary counters in the optional fields are zero.
