#!/usr/bin/env python3
"""Aggregate the split profiles and independently verify captured TLS negotiation."""
import argparse
import collections
import json
from pathlib import Path
import struct

GIB = 1 << 30

def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))

def payload_gib(run):
    return (run["bulk_round_trip_bytes"] + run["probe_round_trip_bytes"]) / GIB

def pcap_packets(file):
    with file.open("rb") as stream:
        header = stream.read(24)
        magic = header[:4]
        if magic in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1"):
            endian = "<"
        elif magic in (b"\xa1\xb2\xc3\xd4", b"\xa1\xb2\x3c\x4d"):
            endian = ">"
        else:
            raise ValueError(f"{file}: unsupported pcap signature {magic.hex()}")
        link, = struct.unpack_from(endian + "I", header, 20)
        if link != 1:
            raise ValueError(f"{file}: expected Ethernet encapsulation, got {link}")
        while packet := stream.read(16):
            size, = struct.unpack_from(endian + "I", packet, 8)
            data = stream.read(size)
            if len(data) != size:
                raise ValueError(f"{file}: incomplete captured packet")
            yield data

def server_hello(body):
    if len(body) < 38:
        return None
    legacy = int.from_bytes(body[:2], "big")
    cursor = 35 + body[34]
    if cursor + 3 > len(body):
        return None
    cipher = int.from_bytes(body[cursor:cursor + 2], "big")
    cursor += 3  # selected cipher and compression method
    version = legacy
    if cursor + 2 <= len(body):
        ext_len = int.from_bytes(body[cursor:cursor + 2], "big")
        cursor += 2
        end = cursor + ext_len
        if end > len(body):
            return None
        while cursor + 4 <= end:
            kind, length = struct.unpack_from("!HH", body, cursor)
            cursor += 4
            if kind == 43 and length == 2:
                version = int.from_bytes(body[cursor:cursor + 2], "big")
                break
            cursor += length
    return f"0x{version:04x}", f"0x{cipher:04x}"

def tls_negotiation(file, port):
    selected = collections.Counter()
    for packet in pcap_packets(file):
        if len(packet) < 54 or packet[12:14] != b"\x08\x00" or packet[23] != 6:
            continue
        tcp = 14 + (packet[14] & 15) * 4
        if len(packet) < tcp + 20 or int.from_bytes(packet[tcp:tcp + 2], "big") != port:
            continue
        data = packet[tcp + (packet[tcp + 12] >> 4) * 4:]
        while len(data) >= 5 and data[0] == 22:
            size = int.from_bytes(data[3:5], "big")
            if len(data) < size + 5:
                break
            messages, data = data[5:5 + size], data[5 + size:]
            while len(messages) >= 4:
                size = int.from_bytes(messages[1:4], "big")
                if len(messages) < size + 4:
                    break
                if messages[0] == 2:
                    hello = server_hello(messages[4:4 + size])
                    if hello:
                        selected[hello] += 1
                messages = messages[4 + size:]
    return [{"version": v, "suite": c, "captured_server_hello_messages": n}
            for (v, c), n in sorted(selected.items())]

def merged_profiles(dir, kind):
    result = {}
    counts = collections.Counter()
    detail_counts = collections.defaultdict(collections.Counter)
    hotspots = {}
    copies = {}
    for peer in ("server", "client"):
        data = read(dir / f"{peer}-{kind}-split.json")
        for group, row in data["totals"].items():
            result.setdefault(group, collections.Counter()).update(row["values"])
            for detail, values in row["by_detail"].items():
                detail_counts[f"{group}/{detail}"].update(values)
        counts.update(data["all"])
        for src, dst in ((data["leaf_hotspots"], hotspots), (data["copy_callers"], copies)):
            for key, value in src.items():
                target = dst.setdefault(key, {**value, "values": collections.Counter()})
                target["values"].update(value["values"])
    run = read(dir / "run.json")
    return {"gib": payload_gib(run), "components": result, "details": detail_counts,
            "all": counts, "leaf_hotspots": list(hotspots.values()), "copy_callers": list(copies.values())}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    root = args.artifacts
    tables = read(root / "summary.json")
    out = {"revisions": (root / "revisions.tsv").read_text().split(), "cases": {}}
    for traffic in ("bulk", "mixed"):
        for role in ("base", "head"):
            tag = f"{traffic}-{role}"
            traced = root / f"trace-{tag}-1"
            run = read(traced / "run.json")
            negotiation = tls_negotiation(traced / "handshake.pcap", run["tunnel_port"])
            if not negotiation:
                raise ValueError(f"{traced}: no TLS ServerHello captured from tunnel port {run['tunnel_port']}")
            rows = tables["trace"][tag]
            writes = [r for r in rows if r["layer"] == "carrier" and r["direction"] == "write"]
            raw = sum(w["complete_outer_record_bytes"] for w in writes)
            records = sum(w["complete_tls_outer_application_records"] for w in writes)
            socket_bytes = sum(w["bytes_returned"] for w in writes)
            # Controlled Go TLS 1.3 AES-GCM application writes use the
            # five-byte header, inner content type and 16-byte tag, with no
            # TLS padding. TLS 1.2 and unknown negotiations have no estimate.
            measured = all(h["version"] == "0x0304" and h["suite"] in ("0x1301", "0x1302")
                           for h in negotiation)
            out["cases"][tag] = {
                "clean": tables["clean"][tag],
                "trace_gib": payload_gib(run),
                "carrier": [row for row in rows if row["layer"] == "carrier"],
                "relay": [row for row in rows if row["layer"] == "relay"],
                "handshakes": negotiation,
                "complete_record_wire_coverage_pct": 100 * raw / socket_bytes,
                "observed_tls_record_preparation_gib_per_gib": ((raw - 22*records) / GIB / payload_gib(run)) if measured else None,
                "cpu": merged_profiles(root / f"profile-{tag}-1", "cpu"),
                "alloc": merged_profiles(root / f"alloc-{tag}-1", "alloc"),
            }
    print(json.dumps(out, indent=2))

if __name__ == "__main__":
    main()
