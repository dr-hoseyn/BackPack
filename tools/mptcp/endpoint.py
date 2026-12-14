"""Manage one explicitly reserved backup endpoint in a dedicated Linux netns."""
import argparse
import datetime
import ipaddress
import json
import random
import re
import subprocess
import time
from pathlib import Path


def demand(snapshot, now):
    stamp = datetime.datetime.fromisoformat(snapshot["taken"])
    if stamp.tzinfo is None or not 0 <= now - stamp.timestamp() <= 65:
        raise ValueError("old or future snapshot")
    stats = snapshot["mptcpmux"]
    sockets = stats.get("sockets", [])
    if (snapshot["transport"] != "mptcpmux" or stats["unverified"] or
            len(sockets) != stats["active"] or len(sockets) > 4096):
        raise ValueError("incomplete sample")
    if not sockets:
        return stamp, "empty"
    busy = False
    for sock in sockets:
        if not 0 <= sock["sample_age_ms"] <= 6000 or not 1 <= len(sock["subflows"]) <= 32:
            raise ValueError("bad path state")
        for path in sock["subflows"]:
            if not path["identified"] or not 0 <= path["weight"] <= 100:
                raise ValueError("unknown subflow")
            busy |= path["health"] in {"congested", "degraded", "stalled"}
            busy |= max(path["tx_bytes_s"], path["rx_bytes_s"]) >= 12500000
    return stamp, "busy" if busy else "quiet"


class Policy:
    def __init__(self):
        self.last = None
        self.state = None
        self.count = 0

    def observe(self, sample, backup):
        stamp, state = sample
        if self.last and stamp <= self.last:
            return
        if self.last and (stamp - self.last).total_seconds() > 65:
            self.count = 0
        self.count = self.count + 1 if self.state == state else 1
        self.state, self.last = state, stamp
        if state == "empty":
            if backup is not None and self.count >= 4:
                return "delete"
        elif backup is None:
            return "add"
        elif state == "busy" and backup and self.count >= 2:
            return "nobackup"
        elif state == "quiet" and not backup and self.count >= 4:
            return "backup"


def endpoint(rows, cfg):
    for row in rows:
        if row["id"] == cfg.id:
            if (row.get("address") != cfg.source or row.get("dev") != cfg.dev
                    or not row.get("subflow") or row.get("signal")
                    or row.get("implicit") or row.get("fullmesh") or row.get("port")):
                raise ValueError("endpoint conflict")
            return bool(row.get("backup"))
    return None


def reconcile(cfg, policy, ip):
    with cfg.snapshot.open("rb") as f:
        data = f.read(4 * 1024 * 1024 + 1)
    if len(data) > 4 * 1024 * 1024:
        raise ValueError("oversized snapshot")
    sample = demand(json.loads(data), time.time())
    status = endpoint(ip("mptcp", "endpoint", "show"), cfg)
    action = policy.observe(sample, status)
    if not action:
        return
    identity = ["id", str(cfg.id)]
    if action == "delete":
        args = ["delete", *identity]
    else:
        links = ip("address", "show", "dev", cfg.dev, "up")
        if len(links) != 1 or not any(
                a["local"] == cfg.source and not a.get("tentative") and
                not a.get("dadfailed") for a in links[0]["addr_info"]):
            raise ValueError("source not ready")
        routes = ip("route", "get", cfg.peer, "from", cfg.source)
        if not routes or routes[0].get("dev") != cfg.dev:
            raise ValueError("unexpected route")
        if action == "add":
            args = ["add", cfg.source, "dev", cfg.dev, *identity, "subflow", "backup"]
        else:
            args = ["change", *identity, action]
    if cfg.apply:
        ip("mptcp", "endpoint", *args, write=True)
    print(json.dumps({"action": action, "applied": cfg.apply, "id": cfg.id}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--dev", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--peer", required=True)
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--apply", action="store_true")
    cfg = parser.parse_args()
    for name in (cfg.dev, cfg.namespace):
        if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,14}", name):
            parser.error("invalid interface or namespace")
    src, dst = map(ipaddress.ip_address, (cfg.source, cfg.peer))
    if (not 1 <= cfg.id <= 255 or src.version != dst.version or src == dst or
            any(a.is_multicast or a.is_loopback or a.is_unspecified or a.is_link_local
                or "%" in str(a) for a in (src, dst))):
        parser.error("invalid endpoint")
    cfg.source, cfg.peer = str(src), str(dst)
    if Path("/run/netns", cfg.namespace).samefile("/proc/1/ns/net"):
        parser.error("refusing the initial network namespace")

    def ip(*args, write=False):
        result = subprocess.run(["/usr/sbin/ip", "-n", cfg.namespace, "-j", *args],
                                capture_output=True, timeout=3, check=True)
        if not write:
            return json.loads(result.stdout)

    policy = Policy()
    failures = 0
    while True:
        try:
            reconcile(cfg, policy, ip)
            failures = 0
        except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as err:
            failures += 1
            print(json.dumps({"error": type(err).__name__, "attempt": failures}), flush=True)
            if failures >= 6:
                raise SystemExit(1)
        time.sleep(min(60, 10 * 2**failures) + random.random())


if __name__ == "__main__":
    main()
