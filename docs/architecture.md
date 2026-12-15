# Architecture

What BackPack is made of, and which part answers which question. The topic
guides beside this one explain how to do things; this one explains where things
are.

---

## One binary, CLI management

`main.go` dispatches before anything else is decided:

| Invocation | What runs |
|---|---|
| `backpack` | the interactive management menu — `internal/menu` |
| `backpack -c <file>` | **engine mode**: one tunnel, from one config |
| `backpack --monitor` | watchdog, Telegram bot, alerts, history — `internal/monitor` |
| `backpack --proxy` | the built-in SOCKS5/HTTP proxy — `internal/localproxy` |
| `backpack --restart-all` / `--telegram-report` | one-shot jobs, run from cron |
| `backpack node exec -` | a management RPC invoked over SSH |

Everything except engine mode is management. Engine mode is the product.

On Linux, a saved Throughput preset also selects the persistent high-concurrency
host policy before opening a generation's listeners, including the first start
after an update. Other transport values are not re-expanded; reverse
`skip_optz` remains an opt-out. The process joins its control-socket server and
finishes socket cleanup before returning from engine mode.

**One process per tunnel.** Each tunnel is its own systemd unit running
`backpack -c /etc/backpack/<name>.toml`. This is the single most valuable
reliability property in the system and it is free: a panic, a leak or a bad
config affects exactly one tunnel, and systemd restarts exactly that one. Any
proposal to run several tunnels in one process is trading it away.

---

## Five engines

`cmd/cmd.go runEngine` chooses, in this order, and the order is load-bearing:

```
        ┌─ [kernel] enabled?      ──yes──►  internal/tunnel/kernel  native L3/L2
        ├─ [awg] enabled?         ──yes──►  internal/amneziawg      independent layer 3
config ─┼─ [l3] table present?    ──yes──►  internal/tunnel/l3       layer 3
        ├─ [direct] table present? ─yes──►  internal/tunnel/direct   layer 4, dials out
        └─ [server]/[client]      ────────►  internal/server + internal/client
                                             the reverse tunnel
```

Each engine has its own configuration table and packet/session lifecycle;
management, metrics and port forwarding are shared where applicable. A file that does not mention
`[l3]` cannot reach the layer-3 engine; one that does never reaches the reverse
tunnel. `L3Config.Enabled()` is one trimmed string, and it is the whole gate.
`[awg]` and `[kernel]` explicitly reject mixed engine configurations.

### The standard kernel engine — `[kernel]`

`internal/tunnel/kernel` owns standard native Linux L3/L2 interfaces, peer
routes and transactional cleanup. It supports WireGuard and IKEv2-managed
IPsec, and an optional authenticated reverse carrier. Native unencrypted
methods do not gain encryption from their identifiers. Management and setup
links use the existing per-tunnel lifecycle. See [kernel tunnels](kernel-tunnels.md).

### The reverse tunnel — `[server]` / `[client]`

The Iran side listens and exposes ports; the kharej side dials out. A control
channel plus a pool of data connections. The built-in transports include
`tcp`, `tcpfwd`, `tcpfwd-xmpp`, `tcpmux`, `stealth`, `ws`, `wss`, `wsmux`,
`wssmux`, [`wssmux-mptcp`](../tools/hybrid/README.md), [`mptcpmux`](mptcp.md), `kcp`, `quic`, `udp`, TLS, gRPC, SSH and DNS-shaped KCP.
`xdi` and `pck` ride the KCP stack over raw and packet sockets.

- `internal/server` / `internal/client` — pick the transport, build its config
- `internal/server/transport` / `internal/client/transport` — the transports
- `internal/utils/handlers` — the forwarding itself: buffered relay, and kernel
  `splice` behind a flag

Managed helpers wrap its private TCP connection: Naive, Xray, and the sing-box
Hysteria2, AnyTLS, ShadowTLS v3 + SS2022 and TUIC modes. The reverse engine still
owns authentication, pooling and forwarding. See [managed protocols](managed-protocols.md)
for native datagram versus reliable reverse UDP behavior.

#### Inside a reverse transport

Each transport is the part that differs — how its tunnel connections are
accepted or dialled, and how a user's connection rides one. What every one of
them has to get the same is shared, on each side:

| Module | Side | What it owns |
|---|---|---|
| `lifecycle.go` | both | the **generation**: one control channel and everything serving it, on one context; ending it and starting the next, one restart at a time |
| `forward.go` (`portForwarder`) | server | the forwarded ports: bind, admit under the limits, queue, release what is still queued when the generation ends |
| `controlloop.go` (`controlLoop`) | both | the control channel's loop: heartbeat, requests for pool connections, the goodbye, bound to the channel its generation started with |
| `internal/controlwire` | both | how a signal travels — one byte on a stream, one binary message on a websocket — and the write bound both ends share |
| `pairing.go`, `pairloop.go` | server | matching a queued user with a tunnel connection |
| `poolmaintain.go` | client | sizing the pool of tunnel connections |

A transport supplies adapters to these — its socket options, what a queued user
asks for, how long its goodbye needs to leave — and nothing else. A fix to one
of them is a fix to all seven transports; the reason for the split, and what it
replaced, is [ADR 0001](adr/0001-reverse-transport-generations.md). A generation
outlives the kharej it serves: a re-dialing kharej is seated in place and no
port is re-bound — [ADR 0005](adr/0005-a-generation-outlives-its-clients.md).

### The direct tunnel — `[direct]`

The same forwarded ports, dialled the other way round: Iran dials out, so it
needs no inbound port of its own. `internal/tunnel/direct`.

### The layer-3 tunnel — `[l3]`

An interface on each host carrying whole IP packets. Noise NNpsk0, explicit
nonces, a 2048-bit replay window (RFC 4303, as WireGuard uses). Carriers include
`udp`, `quic`, `pck`, `sni`, `xdi`, `dns`, `icmp-request`, `icmp-reply`,
`spoof`, `masque`, `hysteria2` and `tuic`.
`internal/tunnel/l3` owns the Noise session; the last two carriers supervise a
restricted sing-box helper and use native UDP, including association recovery.

A reliable carrier is deliberately not an option here — stacking retransmission
under a reliable tunnel is actively harmful, not merely wasteful. The package
doc explains why.

### The independent AmneziaWG engine — `[awg]`

`internal/amneziawg` owns its authenticated point-to-point IP protocol and
exclusive TUN; it does not wrap the Noise engine. `cmd/awg.go` connects this
runtime to normal config reload, sanitized metrics and L3 port forwarding.
Only the peer host is routed. Managed setup pairs identities and installs the
same per-tunnel service. See [AmneziaWG](amneziawg.md) for permissions and scope.

---

## The seam between the engines and everything watching them

This is the piece worth knowing before changing anything.

```
  engine process                    every other process
  ──────────────                    ───────────────────
  internal/metrics  ──writes──►  /etc/backpack/<name>.metrics.json
                                        │
                                        ├──►  the panel
                                        ├──►  the Telegram bot
                                        ├──►  the CLI
                                        └──►  the watchdog
```

The engine writes a JSON health snapshot every thirty seconds: peer, pool
state, control-channel readiness and process resources (goroutines, descriptors,
heap). The panel, Telegram and CLI read this file. Stall detection obtains live
in-memory progress counters through the engine control socket; consumption
totals are not stored. Uptime history retains connection observations only.

It is why the watchdog asks the engine rather than the kernel: a socket outlives
the tunnel it belongs to by a long way, and every failure the watchdog used to
miss looked healthy in the socket table.

---

## Management

| Package | Responsibility |
|---|---|
| `internal/manage` | setup wizards, tunnel edits, Connection Test, updates and migration. Configuration lives in `manage/tunnelspec`, health checks in `manage/health`, host settings in `manage/host`, and backups in `manage/backup`. The `manage/core` and `manage/spec` packages provide systemd operations and shared transport and address types |
| `internal/menu` | the interactive TUI, over `internal/tui`; its screens are tested through a scripted input |
| `internal/telegram` | bot, alerts, scheduled reports. Has a read-only admin tier |
| `internal/node` | the fleet: JSON over the managed server's own SSH, with a closed list of operations |
| `internal/monitor` | the always-on service: watchdog, bot, alerts, history sampler, auto-backup — each in its own supervised goroutine |

The CLI and Telegram bot use shared management operations. For Connection Test,
`conntest.go` owns orchestration on Iran, `conntestcoordinator.go` handles peer
requests, and `conntestkharej.go` runs the peer and its echo servers.
`conntestengine.go` manages temporary engine processes, and `conntestprobe.go`
checks traffic through the test tunnels.

### The fleet

Fleet management connects over the managed server's own SSH. The far side needs no
agent, no daemon and no state — `backpack node exec -` performs one
operation from a closed list and prints the answer. The list is the security
boundary: there is no operation that runs a command, reads a path or installs a
binary.

---

## Update and recovery

```
latest tag ──► signature over SHA256SUMS ──► checksum of the archive
                       │                              │
                    refuse                         refuse
                       ▼                              ▼
              snapshot ──► install ──► migrate ──► restart ──► health check
                                                                    │
                                                              failed? roll back
```

`internal/manage/update.go`, with `migrate.go` as the mechanism that forces a
correction onto a server an older version set up — idempotent, no marker file,
run on every update.

---

## Support packages

`internal/utils/network` (88 files) is where the unusual work lives: Noise,
nonce pools, KCP, uTLS, the spoof and pck carriers, ICMP, outbound routing,
endpoints, TLS config.

`internal/tunnel/portmap` parses the forwarded-port syntax all engines share.
`internal/tunnel/limits` and `internal/server/transport/limits.go` are the
per-tunnel caps. `internal/tunnel/mssclamp` is the MSS clamp.
`internal/metrics`, `internal/tunhist`, `internal/alerthist` are the three
stores. `internal/sysstat`, `internal/geo`, `internal/optimize`,
`internal/schedule`, `internal/debugserver` are the small ones.

---

## Where to start reading

- **A tunnel does not come up** → `backpack check -c <file>` first (the engine's
  own load-time checks), then `cmd/cmd.go`, then the transport under
  `internal/server/transport`
- **A tunnel drops or restarts** → `lifecycle.go` and `controlloop.go` on each
  side, before any one transport
- **Something about setup or editing** → `internal/manage`
- **Layer-3** → `internal/tunnel/l3/doc.go`, then `session.go` and `tunnel*.go` (state, pumps, receive, handshake)

The package comments carry the reasoning — what was tried, what it cost, why the
obvious alternative is wrong. They are the best documentation in the project and
they are worth reading before changing the code they sit on.

---

<div dir="rtl">

## خلاصهٔ فارسی

این صفحه می‌گوید Backpack از چه ساخته شده و کدام بخش به کدام سؤال جواب می‌دهد.
بقیهٔ راهنماها می‌گویند «چطور کاری را بکنی»؛ این یکی می‌گوید «چیزها کجایند».

**یک باینری، هفت حالت.** `main.go` قبل از هر چیز دیگری تصمیم می‌گیرد: `backpack`
منوی مدیریت است؛ `backpack -c <file>` **حالت موتور** است یعنی یک تونل از یک
کانفیگ؛ `--monitor` نگهبان و ربات تلگرام و هشدارها و تاریخچه؛
`--proxy` پراکسی داخلی SOCKS5/HTTP؛ `--restart-all` و `--telegram-report` کارهای
یک‌باره‌ای که از cron اجرا می‌شوند؛ و `backpack node exec -` تنها عملیاتی
که پنل روی یک سرور مدیریت‌شده از طریق SSH اجرا می‌کند. **هر چیزی جز حالت موتور،
مدیریت است. حالت موتور، خودِ محصول است.** هر تونل یک سرویس systemd جداگانه و یک
پروسهٔ جداگانه دارد.

**سه موتور،** و `cmd/cmd.go runEngine` به همین ترتیب انتخاب می‌کند: اگر جدول
`[l3]` باشد → موتور لایه‌۳؛ وگرنه اگر `[direct]` باشد → تونل مستقیم لایه‌۴؛
وگرنه `[server]`/`[client]` → تونل معکوس. **هیچ کلید کانفیگ و هیچ کدی بین‌شان
مشترک نیست.** فایلی که `[l3]` ندارد اصلاً به موتور لایه‌۳ نمی‌رسد، و فایلی که
دارد هیچ‌وقت به موتور معکوس نمی‌رسد.

**درزِ بین موتورها و هر چیزی که تماشایشان می‌کند** — مهم‌ترین چیزی که قبل از
تغییر دادن هر چیزی باید بدانی: **هیچ‌چیز دستش را داخل یک تونل در حال اجرا
نمی‌کند.** موتور هر سی ثانیه یک snapshot از جنس JSON می‌نویسد — ترافیک، peer،
وضعیت استخر، بالابودن کانال کنترل، و آنچه پروسه نگه داشته (goroutine، descriptor،
heap) — و هر پروسهٔ دیگری همان فایل را می‌خواند: پنل، ربات تلگرام، CLI و نگهبان.
برای همین است که نگهبان از خودِ موتور می‌پرسد نه از کرنل: یک سوکت خیلی بیشتر از
تونلی که به آن تعلق دارد زنده می‌ماند، و هر خرابی‌ای که نگهبان قبلاً از دست
می‌داد در جدول سوکت‌ها سالم به‌نظر می‌رسید.

**داخل یک ترنسپورتِ معکوس** فقط چیزی است که واقعاً فرق می‌کند. بقیه — چرخهٔ
**نسل‌ها** (`lifecycle.go`: یک کانال کنترل و هر چیزی که به آن خدمت می‌کند، روی یک
context)، پورت‌های فوروارد (`forward.go`)، حلقهٔ کانال کنترل (`controlloop.go`) و
شکلِ سیگنال‌ها روی سیم (`internal/controlwire`) — یک بار نوشته شده و هر هفت
ترنسپورت از همان استفاده می‌کنند. دلیلش در [ADR 0001](adr/0001-reverse-transport-generations.md) است.

**از کجا شروع به خواندن کنی:** تونل بالا نمی‌آید → اول `backpack check -c <file>`، بعد `cmd/cmd.go` و بعد ترنسپورت
برای مسیرها و `panel/js/api.js` برای هر فراخوانی صفحه. چیزی دربارهٔ راه‌اندازی یا
ویرایش → `internal/manage`. لایه‌۳ → `internal/tunnel/l3/doc.go` و بعد
`session.go` و `tunnel.go`.

**کامنت‌های سر پکیج‌ها استدلال را دارند** — چه چیزی امتحان شده، چه هزینه‌ای داشته،
و چرا جایگزینِ بدیهی غلط است. بهترین مستندات این پروژه همان‌ها هستند و ارزشش را
دارند که قبل از تغییرِ کدی که رویشان نشسته خوانده شوند.

</div>

---
[← Back to the docs index](README.md)

---

*Last verified against Backpack v1.30.0 (2026-12-15)*
