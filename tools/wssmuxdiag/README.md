# WSSMux diagnostics V2.2

This tool integrates the internal V2.2 Go API into an **optional build** of the
tested Variant B tree. The ordinary build uses the existing sources directly.
No Go files in this directory participate in package discovery.

## Build

From the repository root, with Git, Python 3.10+ and Go 1.26.12 on PATH, use
new paths outside the checkout. The commands below target Linux amd64.

```sh
export GOOS=linux GOARCH=amd64 CGO_ENABLED=0
python3 tools/wssmuxdiag/build.py build --out ../backpack-diagnostic
python3 tools/wssmuxdiag/build.py api --out ../wssmux-handlers.a
python3 tools/wssmuxdiag/build.py overlay --out ../wssmux-view
```

- **build** compiles the engine with the observation sites. It starts inactive.
  The stock engine contains no management caller. Go can discard unreachable
  activation and snapshot methods when linking that executable.
- **api** builds the instrumented handlers archive with the callable API for
  inspection. To integrate a trusted Go owner, compile the caller and the
  packages together with the same overlay. Do not mix package archives across
  builds.
- **overlay** writes the seven sources and overlay.json to a new directory.
  Use `go build -overlay=../wssmux-view/overlay.json` for the diagnostic
  caller inside this module. Regenerate after checkout changes. The manifest
  contains absolute paths. Never replace the ordinary files or set GOFLAGS
  globally. The embedded validated.diff applies only inside an empty scratch
  directory. Input SHA-256 checks accept CRLF or LF and stop on source drift.

## Management owner

For a working example see owner_test.go.in. Only explicitly enable a window
from trusted management code in a diagnostic build. No remote endpoint,
configuration option, signal handler or background poller is installed.

1. Call `handlers.StartWSSMuxDiagnostics(optIn, lifetime)` for a positive
   duration up to ten minutes. A nil return means unavailable or disabled.
   Use one owner. Arrange `defer d.Stop(nil)` as a cleanup fallback.
2. Collect passively during the window. Request a cumulative snapshot with
   `d.Request()` and retrieve it later with `d.Take(&report)` into a
   `handlers.WSSMuxDiagnostic`. Both calls are nonblocking. Only one reader
   should consume replies. A rejected request or missed reply is possible.
3. On expiry (`d.Done()`) or early shutdown, call `d.Stop(&report)` once
   from the management path. It joins the worker. Use a report only on true.
   Release the handle. Ignore a failed report even when its counters are zero.

The raw standard snapshot is 6,816 bytes. The fixed pool has 256 observation
slots. Expose only the bounded typed view with its attribution string. Live
counters may span in-flight updates. Leave EvUnit zero for arbitrary streams.
Unknown slow handoffs describe local forwarding stalls, not RTT, remaining bytes
or exact concurrent transfers. Single-transfer scope requires an independent
contract. No payloads or user or connection identifiers enter the export.

Prefer final-only retrieval when sufficient. The separate Linux KVM follow-up
observed **+33.86% recovery P99.9** with live requests. This remains unresolved.
Keep retrieval outside data forwarding. No recovery policy was changed.

## Test and remove

In a native shell with the local Go target, use the commands below serially.
The race detector requires a supported platform and CGO toolchain.

```sh
python3 tools/wssmuxdiag/build.py test
python3 tools/wssmuxdiag/build.py test --race
```

Stop the active owner and rebuild without the overlay to revert. The integration
is confined to this directory. No production config or migration is needed.
