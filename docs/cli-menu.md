# The CLI menu — complete reference

Every option in every menu, including the advanced ones. Open the menu as root:

```bash
sudo backpack
```

Each option carries a short gray description in the terminal; this page is the
long form. For *how to set a tunnel up*, use the
[tutorials](../tutorial/README.md) instead — this page is what each thing **is**.

---

## Main menu

| # | Option | What it does |
|---|--------|--------------|
| 0 | **Connection Test** | Tests Reverse, Direct, AmneziaWG and all standard kernel methods (native/reverse) between Iran and Kharej, with traffic, round trip and speed. After the verdict, select a successful tunnel and enter forwarded ports on either server to configure both ends automatically. Temporary engines are removed; permanent services are created only when setup is selected. See [automatic setup](connection-test-setup.md). |
| 1 | **Setup Iran** | Create the **Iran-side** tunnel that exposes ports. Asks the direction first — reverse or direct. |
| 2 | **Setup Kharej** | Create the **kharej-side** tunnel that holds the real service. Accepts a Setup Link directly, or opens manual setup. |
| 3 | **Manage** | Everything about existing tunnels, plus the diagnostics. [↓](#3-manage) |
| 4 | **Backup & Restore** | The whole configuration as one `.tar.gz`. [↓](#4-backup--restore) |
| 5 | **Optimize** | Applies system-wide kernel/network tuning: BBR + fq, socket-buffer ceilings, file-descriptor limits. Answer yes and it prints each change. A reboot is recommended for the file-limit changes. The default ephemeral range is `32768 60999`; a selected high-concurrency profile is preserved. Throughput selects that profile automatically on Linux. See [service ports](#optimize-and-your-service-ports) |
| 6 | **Telegram Bot** | Reports, alerts and control from Iran. [↓](#6-telegram-bot) |
| 7 | **Update** | Verified update with automatic rollback. [↓](#7-update) |
| 8 | **Uninstall** | Removes everything Backpack installed. |
| 9 | **Exit** | |

Connection Test includes **Naive / HTTP2**, **XHTTP / TLS** and **REALITY / Vision**.

The terminal tables keep full protocol names aligned and show a status summary.
Narrow terminals use a compact live table: **R** = reverse, **D** = direct and
**S** = spoofing. **LOSS** is the percentage of echo/probe attempts that failed,
using attempts actually made rather than the planned total. Pending, skipped or
unmeasured tests show `-`. This measures tunnel delivery; transport retransmissions
can hide network packet loss. Long diagnostics and settings explanations wrap
under their own columns.

در جدول ترمینال، ستون **LOSS** درصد درخواست‌های تست ناموفق را از تعداد تلاش‌های
انجام‌شده نشان می‌دهد. برای تست در حال اجرا، ردشده یا اندازه‌گیری‌نشده، `-` نمایش
داده می‌شود. این عدد کیفیت تحویل ترافیک تونل را نشان می‌دهد؛ بازفرستادن بسته‌ها
می‌تواند پکت‌لاست شبکه را پنهان کند. در نمای فشرده، **R**، **D** و **S** به‌ترتیب
یعنی معکوس، مستقیم و تست جعل IP.

Finished tests show separate recommendations for **Download**, **Games / calls**
and **Stability**, in the terminal, per IP path and across the
completed IPv4/IPv6 paths. Download ranks verified download throughput, then
upload. Games/calls ranks echo loss, then round trip plus twice the measured
jitter; it is an echo-based comparison, not an application or gaming benchmark.
Stability ranks echo loss, speed-sample convergence, jitter and worst round trip.
These choices retain their own IP path and Direct SNI domain. They do not change
any tunnel automatically. The existing preset/MTU/timer settings still describe
the fastest-download choice. A short successful sample does not prove long-term
uptime; repeat measurements on the actual route. Unknown measurements are not
treated as zero latency or proof of speed stability. Both peers should be updated
to show these new recommendations; older verdicts retain the original table.

پیشنهادهای دانلود، بازی و تماس، و پایداری جدا هستند و هرکدام آدرس و SNI خودشان
را دارند. معیار بازی، تأخیر و نوسان اکو است؛ پایداری این نمونه به معنی تضمین
پایداری چندساعته نیست. تنظیمات پیشنهادی قبلی برای گزینهٔ سریع‌تر در دانلود است.
The normal installer includes the pinned helpers on Linux glibc amd64/arm64
(`BP_HELPERS=naive,xray`); run it on both servers before testing.
A missing helper is shown as **SKIPPED** with its reason.

Direct SNI automatically compares `www.speedtest.net`, `www.microsoft.com` and
`www.apple.com` over separate temporary tunnels on each selected IP path.
Every domain must pass the normal echo/persistence and download/upload tests;
an HTTPS website check is not used as its tunnel verdict. The CLI labels the
rows **SNI #1–#3** and lists the corresponding domains; the panel displays the
domain on each row. **Best settings → Direct SNI** shows the fastest candidate
that stayed up. If all fail, no SNI is recommended. Update both servers before
using automatic candidates; an older Kharej is reported as skipped.

The live table fits the terminal's current width and height. Small terminals
show active tests first, with a visible count of the displayed rows; the final
report includes every result. Resizing redraws the viewport. Titles, values
and notes use the normal Backpack red/white/gray palette.

The preparation screen lists IPv4 and IPv6 together with separate **ready /
skipped** counts. Shared prerequisite warnings appear once, labelled with the
paths they affect. PCK, SNI, xDi and MASQUE run over IPv4 and IPv6. MASQUE uses a temporary private certificate, verified by the Iran side; its private key stays on Kharej. IP spoofing probes remain IPv4-only and are skipped on IPv6; those exclusions
are listed too. **Skipped** means a test was not run, rather than a failed
network measurement. The optional-helper installer updates the BackPack binary
as well, so use the same intended build on both servers before starting a new test.

Iran automatically selects a reachable REALITY cover endpoint after verifying its certificate,
TLS 1.3 and HTTP/2 support; no cover question is asked. If no candidate is
reachable, only REALITY is skipped with its reason. Naive and XHTTP use a temporary certificate verified
by the peer; private keys remain on Iran and all temporary files are removed
when the test ends. Use matching Backpack builds on both sides. An **OK** row
requires every scheduled echo and the checked bulk transfer to complete;
interruption, corruption and setup failures cannot pass as steady traffic.

Managed HTTPS tunnels created on Iran also export a **Setup Link** for Kharej's
terminal or `backpack link apply`. It carries the public endpoint, internal
reverse port, matching helper credentials, and private certificate trust when
needed. REALITY carries only its public key; server private keys and local
binary paths are never included. Both servers need the same updated build and
the optional helpers. Generate the link on Iran.

A red banner above the menu appears when a newer release exists. It reads a
cached answer, so a slow or blocked GitHub never delays the menu.

---

## 1 & 2 — the setup wizards

The questions, in the order they are asked. `[Y/n]` marks the default.

### Setup Iran

Iran offers **Reverse**, **Direct**, **Automatic**, **AmneziaWG** and
[**Standard Kernel L3 / L2**](kernel-tunnels.md).
[Automatic](automatic-setup.md) asks for forwarded ports and prepares the
compatible managed paths and paired link. The table below describes manual
Reverse setup; Direct is listed after it. Kharej accepts a Setup Link before
asking for a direction or transport.

Set up the **Iran server first**; its summary shows a setup link the kharej
server pastes.

| Prompt | Notes |
|---|---|
| **Select Transport Family** / **Select … Transport** | TCP / UDP / WebSocket / ICMP, then the variant. Reverse xDi is under ICMP and needs Linux plus root or `CAP_NET_RAW` on both ends. [Transports](transports.md) |
| **Iran IP Or Domain (What Kharej Dials)** | this server's detected public IP is the default; the setup link carries it to kharej |
| **Backup Addresses For The Kharej** | optional — this server's other IPs, a domain, a CDN edge (`host` or `host:port`). The link carries them and the kharej fails over to them on its own |
| **Tunnel Port** | what the client dials. Refused if already in use for that protocol. `85.10.11.51:443` pins it to one address — see [Port mappings](port-mappings.md#binding-to-one-local-address) |
| **Listen On IPv6 As Well** `[y/N]` | only for a bare port; binds `::`, which accepts IPv4 too on a dual-stack host |
| **Forwarded Ports** | `443`, `443=127.0.0.1:2096`, `443=a:1\|b:2`, `10000-10009`, `85.11.12.13:443=127.0.0.1:2096`, comma separated. [Every form](port-mappings.md) |
| **Tunnel Name** | names the service (`backpack-<name>`) and the config file |
| **Security Token** | generated here — press Enter. The setup link carries it |
| **Carry UDP As Well As TCP On Those Ports** `[y/N]` | off by default. [Forwarded UDP](forwarded-udp.md) |
| **TLS Certificate** | wss/wssmux only — Self-Signed, Let's Encrypt, or Existing Files |
| **Simple Token Auth** `[y/N]` | wss/wssmux only — for a TLS-terminating proxy in front |
| **TCP Flag Pattern** / interface override | pck only. [TCP + PCK](tcp-pck.md) |
| **Send Real Client IP (PROXY Protocol)** `[y/N]` | where the transport can carry it. [Real client IP](real-client-ip.md) |
| **How Should The Tunnel Be Tuned?** | [Presets](performance-presets.md) |
| **Fine-Tune The Advanced Settings** `[y/N]` | [↓ the advanced settings](#the-advanced-settings-fine-tune) |
| **Restart This Tunnel On Both Servers Every N Hours (0 = Off)** | off by default — the tunnel recovers from a dropped path on its own. When set, both servers restart it at the same moment (a systemd timer in UTC; the link carries the schedule) |

Then one short summary — *Reverse TCP*, where it listens, the address kharej
dials, the forwarded ports and where each lands on kharej, the certificate,
tuning, config file — with two ways to build the kharej under it, and **Create
This Tunnel**:

- **Setup Link** — the `backpack://…` line, for a kharej that already runs
  Backpack: paste it under Setup Kharej → Setup Link (or run
  `backpack link apply '<link>'` there). If Iran has configured a transport
  fallback chain, the link gives Kharej the same order and dwell time.
- **Install BackPack And Set Up This Tunnel** — one command, run as root on a
  kharej without Backpack: it installs Backpack, builds the tunnel from the
  link, starts it and says whether it connected. Nothing is asked.

Both are shown again under **Manage tunnels → the tunnel → Setup Link**. A
link can be pasted as it arrived — inside a message, in quotes, broken over two
lines. Applying the same link twice on one kharej is refused: a second tunnel
with the same token would take the connection from the first.

### Setup Iran / Setup Kharej → Direct

A direct tunnel is always a full IP tunnel wrapped in Backpack's own GRE, so
there is nothing to choose about the shape or the framing — only how it travels.
[Direct tunnel](l3-direct-tunnel.md)

Set up the **Iran server first**; its summary shows a setup link the kharej
server pastes. The Iran questions, in order:

| Prompt | Notes |
|---|---|
| **Select Direct Transport Family** | **ICMP**, **TCP**, **UDP**, **HTTPS**, or **IP Spoofing** |
| **Select … Carrier** | ICMP: **xDi**, **ICMP Requests**, **ICMP Replies**; TCP: **PCK**, **SNI Spoofing**; UDP: **UDP**, **Quic**, **DNS (EDNS0)**; HTTPS: **MASQUE (HTTP/3)**; IP Spoofing: **IP Spoofing**. Both ends choose the same carrier. Back returns to the family list. |
| **Kharej IP Or Domain** | Iran dials out; DNS additionally needs inbound UDP on the paired receive port |
| **Tunnel Port** `[9000]` (DNS: `[53]`) | what kharej binds and Iran reaches; DNS receives on this port at both ends |
| **Forwarded Ports (Blank For TUN)** | optional. Blank is a plain private network that routes what it is given. A port something here already listens on (another service's port) is refused |
| **Tunnel Name** | names the service and the config file |
| **Security Token** | generated here — press Enter. The setup link carries it to kharej |
| **Carry UDP As Well As TCP On Those Ports** `[y/N]` | only when ports were given |
| **Turn On Error Correction (FEC)** `[y/N]` | for a route that drops packets; about a third more traffic |
| **Spread The Tunnel Over Several Sockets** `[y/N]` / **How Many Sockets (2-8)** | UDP only — for a provider that limits each connection. One port per socket from the tunnel port up, open on kharej; the summary shows the range |
| **How Should The Tunnel Be Tuned?** | Turbo / Balance / Aggressive — the queue and the socket buffers. [Presets](performance-presets.md) |
| **Fine-Tune The Advanced Settings** `[y/N]` | tunnel addresses (a free `10.10.N.0/30` by default), starting MTU, interface name, GRE key, segment cap, caps |
| **Restart This Tunnel On Both Servers Every N Hours (0 = Off)** | as for reverse above |

Then one short summary — interface, where it dials, forwarded ports, tuning,
config file — with the **Setup Link** (`backpack://…`) and the one-line
**Install BackPack And Set Up This Tunnel** under it, as for reverse, and
**Create This Tunnel**. The link is shown again under **Manage tunnels → the
tunnel → Setup Link**.

The panel uses the same families, with its existing CLI-only restrictions for IP and SNI spoofing.

On kharej: the same carrier, then **How Do You Want To Set Up This Side?** —
**Setup Link** (paste the line; asks only for a name) or **Manual** (tunnel
port, both tunnel addresses as Iran printed them, a name, and the Iran
server's token, which kharej never generates). A spoof kharej is also asked
for the Iran server's real IP.

**IP Spoofing** and **SNI Spoofing** keep the classic wizard: no setup link,
both ends set up by hand, the **kharej** side suggests the token and the Iran
side pastes it (left blank, Iran generates one to carry over), and both are
asked the tunnel addresses. Their answers — which forged source a route
carries, which domain it lets through — are worked out on each machine.

The MTU is not a question worth agonising over: the tunnel measures the path
once it is up and corrects the interface itself.

### Setup Kharej

Choose **Setup Link** to infer the tunnel kind, protocol and paired settings
from Iran's link. A missing public address or certificate/key belonging to this
machine is requested only when needed. Choose **Manual Setup** to select the
direction and carrier yourself. The table below describes manual Reverse setup:

| Prompt | Notes |
|---|---|
| **Iran IP Or Domain** | resolved and checked: a CDN in front of a raw transport, or an AAAA record that would send the tunnel over IPv6, is warned about |
| **Tunnel Port** | the same one Iran binds |
| **Tunnel Name** | |
| **Security Token (From The Iran Server)** | no default — paste Iran's |
| **Edge IP (Optional, For A CDN)** | WebSocket family only — connect to a CDN edge rather than the server address |
| **Simple Token Auth**, **TCP Flag Pattern** | as above, where the transport calls for them |
| **Optional Connection Settings** `[y/N]` | opens: **Proxy URL** (not on datagram transports), **Interface** / **Source Address** (multi-homed hosts only), **Backup Addresses**, then **Automatic Failover To The Healthiest Address** or **Load Balance Over All Addresses**. [Failover](failover-load-balancing.md) |
| **How Should The Tunnel Be Tuned?** | the same one as Iran |
| **Fine-Tune The Advanced Settings** `[y/N]` | |

---

## 3 — Manage

| Option | What it does |
|---|---|
| **Manage Tunnels** | Per-tunnel actions. [↓](#manage--manage-tunnels) |
| **Status** | A live table of every tunnel: role, transport, state and uptime. |
| **Health Check** | Tests the server, the panel and every tunnel, and prints a **fix** under each problem it finds. Start here when something is wrong. [More](health-check.md) |
| **Link Test** | Measures the real route (latency, jitter, loss) and recommends a transport with matching timers. On a lossy link it names the exact FEC ratio and offers to apply it. [More](choosing-a-transport.md) |
| **Exit Health** | Scores and ranks every server address of a tunnel by `rtt + 2·jitter + 20·loss%`, and offers to pin the healthiest as the primary. The manual companion to health failover. |
| **IP Spoofing Tester** | Two-node test that finds which forged source IPs actually cross the path. [More](ip-spoofing.md#the-ip-spoofing-tester) |
| **Tunnel Metrics** | Connection health, pool and process resources, plus KCP retransmits, loss and FEC recovery. Consumption totals are not collected. [More](tunnel-metrics.md) |
| **Restart ALL** | Restarts every tunnel at once and reports how many failed. |
| **Auto Refresh** | Restart every tunnel every N hours. `0` disables it. |
| **Built-in Proxy** | Makes this node its own SOCKS5/HTTP backend, so nothing separate has to be installed behind the tunnel. [↓](#manage--built-in-proxy) |
| **File Locations** | Where every config, service, log and backup lives. [More](server-layout.md) |

### Manage → Manage Tunnels

Pick a tunnel, then:

| Action | What it does |
|---|---|
| **Edit** | Everything about the tunnel's configuration. [↓](#manage--manage-tunnels--edit) |
| **Start / Stop / Restart** | The systemd service for that tunnel. |
| **Live Log** | Streams the journal. Ctrl+C returns. |
| **Delete** | Removes the tunnel permanently, after a confirm. |

### Manage → Manage Tunnels → Edit

The screen opens with a summary of the tunnel's current settings, then offers
only the entries that apply to its role and transport.

**On a server (Iran) tunnel:**

| Entry | What it does |
|---|---|
| **Change tunnel port** | The control port clients dial. Checked against what is already bound *on that protocol*. **Change the client to match**, or it cannot reconnect. |
| **Change forwarded ports** | Enter the **full new list**, not an addition. |
| **Change transport** | Switches the carrier, keeping name, token and ports. **Switch the other side too.** A TLS transport generates a self-signed certificate automatically if needed. |
| **Change performance preset** | Rewrites **every** tuning value — buffers, pool size, mux windows, and on KCP the ARQ and FEC settings. Use the same preset on both ends. |
| **Real client IP** | PROXY protocol v2. **The service must be set to accept it first** or every connection breaks. [More](real-client-ip.md) |
| **Limits** | Max simultaneous connections and Mbit/s for this tunnel as a whole; `0` = unlimited. Warns below 10 connections — one browser opens more. [More](limits.md) |
| **Forward UDP** | Carry UDP on the exposed ports too. Off by default. [More](forwarded-udp.md) |
| **TCP MSS clamp** | Non-datagram transports only. Leave at 0 unless Health Check reports a smaller path MTU — it prints the number. **Same value on both ends.** [More](mss-clamp.md) |
| **TCP packet flags** | `pck` only. What this end's flag field says; each end decides its own, so they need not match. [More](tcp-pck.md) |
| **IP Spoofing** | `spoof` only. The forged source, the profile, and everything else. [More](ip-spoofing.md) |
| **Certificate** | wss/wssmux only. Switch between self-signed and Let's Encrypt. [More](../tutorial/websocket-tls.md) |

**On a client (kharej) tunnel:**

| Entry | What it does |
|---|---|
| **Change server tunnel port** | Must match the server side. |
| **Change server address** | The Iran IP or domain. |
| **Change transport** | As above — switch both ends. |
| **Backup server addresses** | The full new list; empty clears them. The client walks the list until one answers. [More](failover-load-balancing.md) |
| **Automatic Address Failover** | Prefer the healthier address. WebSocket carriers steer new data connections. Other supported TCP carriers reconnect the tunnel on a switch. Supports IPv4 with IPv6 backup on the same server. [More](failover-load-balancing.md#ipv4-primary-with-ipv6-backup) |
| **Change performance preset** | As above. |
| **Load balancing** | Off: backups are spares, used one at a time. On: connections are spread over all of them at once. **Every address must reach the same server.** |
| **TCP MSS clamp**, **TCP packet flags**, **IP Spoofing** | As on the server, where the transport applies. |

Every edit is written and applied in one go, and **reverted automatically if the
tunnel does not come back up**.

### Manage → Built-in Proxy

This node serves its own SOCKS5 or HTTP proxy on a loopback port, so the tunnel
exit *is* the proxy — no xray, no panel, nothing separate to keep running. Then
forward a tunnel port to `127.0.0.1:<that port>`.

| Prompt | Notes |
|---|---|
| **Proxy type** | SOCKS5 (works for most apps, carries UDP too) or HTTP (for clients that only take an HTTP proxy) |
| **Port to listen on** | loopback only; you choose, nothing is assumed |
| **Require a username/password** | set one unless the forwarded port on the Iran server is closed to everyone but you. The proxy binds loopback here, but the tunnel forwards it to a public port there, and the tunnel token authenticates the two servers — not the people using the port. Without auth it is an open proxy for anyone who reaches that port. |

Whatever the answer, the proxy refuses to reach this server itself: loopback,
unspecified, link-local (the cloud metadata address among them) and multicast
destinations are refused after the name is resolved, for SOCKS5 CONNECT, SOCKS5
UDP and the HTTP proxy. Other private addresses stay reachable — reaching a LAN
behind the kharej is a common reason to run it.

---

## 4 — Backup & Restore

A backup bundles **every tunnel, Telegram settings, TLS
certificates and the auto-refresh schedule** into one portable `.tar.gz` under
`/root/BackPack/backups`.

| Option | Notes |
|---|---|
| **Create a backup file** | Choose the directory; the file is timestamped. **Keep it private — it contains tunnel tokens and keys.** |
| **Restore from a backup file** | Pick one from the folder or enter a path. **Overwrites** existing tunnels and settings, after a confirm. The panel is restarted so a restored password takes effect. |

[More](backup-restore.md)

---

## 6 — Telegram Bot

The header shows the report interval, relay status, alert summary and admin
count.

| Option | Notes |
|---|---|
| **Configure / Update bot** | token, admin id, and how the bot reaches Telegram (automatic through a tunnel peer, always a named tunnel, or direct) |
| **Alerts** | warn when CPU, memory or disk crosses a threshold, a tunnel goes down or comes back, or a new release appears — each with a recovery message. [More](alerts.md) |
| **Admins** | who else may use the bot, and who may only look |
| **Diagnose relay** | names the exact hop that is broken when messages do not arrive |
| **Send a test report now** | verifies the whole chain |
| **Disable reports** | stops the scheduled reports |

[More](telegram-bot.md)

---

## 7 — Update

| Option | Notes |
|---|---|
| **Check for updates** | Downloads the release, **verifies it against the published SHA-256**, installs it, and rolls back automatically if a tunnel does not come back up. Anything that cannot be verified is refused rather than installed |
| **Restore points** | Go back to a previous version |
| **Release channel** | stable only, or also test pre-releases |

[More](updates.md)

---

## The advanced settings (Fine Tune)

Asked at the end of both setup wizards behind
**"Fine-Tune The Advanced Settings"** (default: no), and available
per-tunnel under **Manage → Edit**.

**You do not need any of these.** The preset has already filled in every value,
and each prompt starts from the preset's answer — anything you leave alone keeps
it. Editing them marks the tunnel **Custom**, so a later preset change will not
silently overwrite your answers.

### Asked on both roles

| Setting | What it is |
|---|---|
| **TCP_NODELAY** | Sends small writes immediately instead of waiting to coalesce them. On = lower latency, slightly more packets. |
| **Keepalive period (seconds)** | How often the connection is probed for liveness. |
| **Heartbeat interval (seconds, 0 to disable)** | The tunnel's own liveness message. Too short wastes bandwidth on a slow link; too long delays noticing a dead peer. Link Test derives a value from your real round trip. |
| **Log level** | `info` (default), `debug`, `warn`, `error`. |
| **Write logs as JSON** | For a log collector or a script. The human-readable text format stays the default. |

### Server only

| Setting | What it is |
|---|---|
| **Channel size** | The queue between the accept loop and the forwarders. Bigger absorbs bursts at the cost of memory. |

> **Forward UDP** used to be asked here. It is now asked in the main server flow,
> right after the exposed ports — and changed afterwards from
> **Edit → Forward UDP**.

### Client only

| Setting | What it is |
|---|---|
| **Connection pool size** | How many connections are kept ready to carry a forward, so a new one need not be dialled first. |
| **Aggressive pool** | Refills the pool harder — faster under bursty load, more idle connections. |

### Non-datagram transports

| Setting | What it is |
|---|---|
| **TCP MSS clamp (bytes, 0 = automatic)** | The largest TCP payload the tunnel puts in one packet. **Keep it at 0** unless Health Check reports the path cannot carry full-sized packets; it prints the number, and both ends need the same one. Deliberately not part of any preset. [More](mss-clamp.md) |

### Mux transports (tcpmux, tcpfwd-xmpp, wsmux, wssmux)

| Setting | What it is |
|---|---|
| **Mux connections/sessions** | How many real connections carry the multiplexed streams. |
| **Mux version** | smux protocol version, 1 or 2. |
| **Mux frame size** | The largest chunk written per frame. |
| **Mux receive buffer** | Per-session receive window — the ceiling on in-flight data for the session. |
| **Mux stream buffer** | Per-stream window, which is what stops one heavy stream consuming the session. |

**TCP Forward (XMPP)** uses a shared receive budget. Its advanced settings
offer **Mux connections**, **Mux frame size** and **Mux receive buffer**.

### KCP transports (kcp, xdi, spoof, pck)

| Setting | What it is |
|---|---|
| **KCP MTU (bytes)** | Keep it **below the path MTU**. |
| **KCP interval (ms)** | The tick. Lower reacts faster and costs CPU; 10 ms on the gaming presets. |
| **KCP send window / receive window (packets)** | Packets in flight. With congestion control off the window **is** the queue — bigger is not better for ping. |
| **FEC data shards** | Packets per parity group. `0` disables error correction. |
| **FEC parity shards** | Losses repairable per group. |

The shard counts must match on both ends. [More](../tutorial/udp-kcp-fec.md)

### Plain `tcp` only

| Setting | What it is |
|---|---|
| **Zero-copy forwarding (experimental)** | Lets the kernel move bytes directly between the two sockets. The fastest path here and the least proven — try it on a spare tunnel first. Linux only, plain `tcp` only, and only when the tunnel has no bandwidth limit; anything else quietly keeps the buffered path. Purely local, so the two ends need not agree. |

---

## Optimize and your service ports

Optimize tunes the kernel for a machine carrying a lot of connections. Its
default policy keeps the normal ephemeral range. Throughput, or the explicit
high-concurrency command, selects a wider range with service-port reservations;
Optimize preserves that choice. See [high-traffic tuning](high-traffic.md).

The ephemeral range is the set of ports the kernel hands out as the *source*
port of outgoing connections. On Linux it is `32768 60999` by default, and
Optimize leaves it there unless the capacity profile is selected. Widening it
without reservations — which this used to do, to `1024 65535` —
means every service port on the machine is inside the range something can be
given, and **a port held as the source of an outgoing connection cannot be bound
by the service that owns it**.

That failure is unusually hard to read, because the port is taken by a
connection rather than a listener:

```
$ ss -tlnp | grep 62050        # what everyone runs
                               # → nothing at all

$ ss -tnp | grep 62050         # what is actually there
ESTAB 127.0.0.1:62050 127.0.0.1:46877 users:(("some-process",pid=...))
```

So the service fails to start with `address already in use`, and the usual
command to find the culprit shows an empty result. It is intermittent by nature
— it depends on which source port the kernel happened to pick — which is why it
can appear weeks after everything was set up, and clear when whatever held the
port is restarted.

Optimize also writes the ports your tunnels listen on into
`net.ipv4.ip_local_reserved_ports`, so a tunnel port that *does* fall inside the
range can never be taken this way either.

**If a service on your server cannot bind its port**, check the range first:

```bash
cat /proc/sys/net/ipv4/ip_local_port_range      # default: 32768 60999; capacity: 10240 65535
grep -r ip_local_port_range /etc/sysctl.conf /etc/sysctl.d/
ss -tnp | grep <the port>                       # -tnp, not -tlnp
```

A wider range must preserve fixed service ports in `ip_local_reserved_ports`.
The capacity profile reserves existing TCP listeners and configured tunnel
ports before widening; add stopped services and fixed UDP services explicitly.

---

<div dir="rtl">

## خلاصهٔ فارسی

همه‌چیز از یک منو در دسترس است: `sudo backpack`.

**منوی اصلی:** ۱) ساخت سرور ایران ۲) ساخت کلاینت خارج ۳) مدیریت ۴) پشتیبان‌گیری
و بازگردانی ۵) بهینه‌سازی کرنل (BBR، بافرها، محدودیت فایل) ۶) ربات
تلگرام ۸) آپدیت (با بازگشت خودکار) ۹) حذف کامل.

**منوی Manage** علاوه بر مدیریت تونل‌ها این‌ها را دارد: **Status** (جدول زنده)،
**Health Check** (مشکل را پیدا می‌کند و زیر هرکدام راه‌حل می‌نویسد — از اینجا
شروع کن)، **Link Test** (مسیر را می‌سنجد و ترنسپورت و نسبت FEC پیشنهاد می‌دهد)، **Exit Health**
(امتیازدهی و رتبه‌بندی همهٔ آدرس‌های سرور)، **IP Spoofing Tester**،
**Tunnel Metrics**، **Restart ALL**، **Auto Refresh**، **Built-in Proxy**
(خود این سرور SOCKS5/HTTP شود) و **File Locations**. پراکسی داخلی را بی‌رمز
نگذار مگر پورتِ forward‌شده روی سرور ایران به روی همه جز خودت بسته باشد: توکن
تونل دو سرور را احراز می‌کند، نه کسی را که از پورت استفاده می‌کند. در هر حال به
loopback، link-local (از جمله metadata ابر) و multicast خودِ سرور وصل نمی‌شود.

**منوی Edit** بسته به نقش و ترنسپورت فرق می‌کند. روی سرور: پورت تونل، پورت‌های
forward شده، ترنسپورت، پریست، آی‌پی واقعی کاربر، محدودیت‌ها، **Forward UDP**،
MSS clamp، فلگ‌های TCP (فقط pck)، IP Spoofing (فقط spoof) و گواهی (فقط wss).
روی کلاینت: آدرس و پورت سرور، ترنسپورت، آدرس‌های پشتیبان، پریست و لود بالانس.
هر تغییر یک‌جا نوشته و اعمال می‌شود و **اگر تونل بالا نیامد خودکار برمی‌گردد
عقب**.

**تنظیمات پیشرفته (Fine Tune)** آخر ویزارد پرسیده می‌شود و پیش‌فرضش «نه» است —
**به هیچ‌کدامشان نیاز نداری**، چون پریست همه را پر کرده. اگر دستی عوضشان کنی
تونل «Custom» علامت می‌خورد تا تغییر پریست بعدی جواب‌هایت را پاک نکند. شامل:
TCP_NODELAY، keepalive، heartbeat، سطح لاگ، لاگ JSON؛ روی سرور channel size؛
روی کلاینت اندازهٔ pool و aggressive pool؛ MSS clamp؛ تنظیمات mux؛ تنظیمات KCP و
FEC؛ و zero-copy (فقط روی tcp ساده).

</div>

---
[← Back to the docs index](README.md)

---

*Last verified against Backpack v1.28.2 (2026-12-09)*


Connection Test also provides [saved history and repeated-run comparison](connection-test-history.md)
from its History choice or `backpack test history|compare [--json]`.
