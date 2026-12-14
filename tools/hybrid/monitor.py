"""Read-only Linux Hybrid monitor for one tunnel port. No peer addresses in output."""
import argparse
import json
import re
import subprocess
import time


def sockets(family, port):
    result = subprocess.run(
        ["ss", "-H", "-O", "-n", "-i", family, "state", "established",
         f"( sport = :{port} or dport = :{port} )"],
        text=True, capture_output=True, timeout=5, check=True,
    )
    return parse(result.stdout)


def parse(text):
    rows = {}
    for line in text.splitlines():
        # iproute2 may include Netid and/or State before Recv-Q.
        fields = line.split()
        while fields and not fields[0].isdigit():
            fields.pop(0)
        if len(fields) < 4 or not fields[1].isdigit():
            continue
        key = tuple(fields[2:4])
        attrs = dict(item.split(":", 1) for item in fields[4:] if ":" in item)
        attrs["sendq"] = int(fields[1])
        attrs["flags"] = set(fields[4:])
        rows[key] = attrs
    return rows


def sample(port):
    parents = sockets("-M", port)
    tcp = sockets("-t", port)
    return {key: (meta, tcp.get(key, {})) for key, meta in parents.items()}


def number(row, field):
    value = row.get(field)
    if value is not None and str(value).isdigit():
        return int(value)
    return None


def summarize(before, after, seconds):
    rows = []
    for index, key in enumerate(sorted(after), 1):
        parent, tcp = after[key]
        old, prev = before.get(key, ({}, {}))
        stable = bool(parent.get("token")) and parent["token"] == old.get("token")

        def rate(field):
            # Prefer MPTCP payload counters on kernels that expose them.
            for current, prior in ((parent, old), (tcp, prev)):
                x, y = number(current, field), number(prior, field)
                if stable and x is not None and y is not None and x >= y:
                    return round(8e-6 * (x-y) / seconds, 3)
            return None

        rtt = tcp.get("rtt", "").split("/")[0]
        rows.append(dict(
            row=index, verified="remote_key" in parent["flags"],
            fallback="fallback" in parent["flags"],
            paths=number(parent, "subflows_total"),
            rtt_ms=float(rtt) if re.fullmatch(r"\d+(\.\d+)?", rtt) else None,
            send_queue_B=parent["sendq"], tx_Mbps=rate("bytes_sent"),
            rx_Mbps=rate("bytes_received"), retrans_B=number(tcp, "bytes_retrans"),
        ))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int)
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if not (1 <= args.port <= 65535 and 1 <= args.interval <= 300 and args.count >= 1):
        parser.error("Use a valid port, a 1–300 second interval and a positive count")
    prior = sample(args.port)
    at = time.monotonic()
    for _ in range(args.count):
        time.sleep(args.interval)
        current = sample(args.port)
        end = time.monotonic()
        rows = summarize(prior, current, end-at)
        if args.json:
            print(json.dumps({"time": time.time(), "seconds": end-at, "carriers": rows}), flush=True)
        else:
            print(f"{len(rows)} MPTCP sockets including control. Rates in Mbps. Missing counters shown as -")
            print("  row  verified fallback paths   RTT_ms   sendq_B  tx_Mbps  rx_Mbps  retrans_B")
            for row in rows:
                print(" ".join(str(v if v is not None else "-").rjust(w)
                               for v, w in zip(row.values(), (5, 9, 8, 5, 8, 9, 8, 8, 10))))
        prior, at = current, end


if __name__ == "__main__":
    main()
