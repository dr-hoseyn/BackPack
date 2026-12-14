"""Audit one or more complete, isolated loss lab serial logs.

Run python loss_report.py out run.log [...]. Each file stays a separate
experiment. No replacement samples, pooled repetitions or best-run selection.
"""
import json
from collections import defaultdict
from pathlib import Path
from statistics import median
import sys


def parse(path):
    rows = []
    row = arm = None
    finished = False
    for line in path.read_text(errors="replace").splitlines():
        if line.startswith("ARM "):
            if row or arm:
                raise ValueError(f"{path}: previous sample missing")
            _, rto, width, loss = line.split()
            arm = dict(rto_ms=int(rto.removeprefix("r")), width=int(width), loss=loss)
        elif line.startswith("BEGIN "):
            if row or not arm:
                raise ValueError(f"{path}: invalid BEGIN")
            _, rep, case, mode, n, size, duration = line.split()
            row = dict(arm, trial=path.stem, rep=int(rep), case=case, mode=mode,
                       n=int(n), size=int(size), duration=duration, errors=[], netem=[])
            arm = None
        elif row and line.startswith("LAB_NETEM "):
            row["netem"].append(line)
        elif row and line.startswith("MEASURE "):
            if "sample" in row:
                raise ValueError("duplicate measurement")
            row["sample"] = json.loads(line[8:])
        elif row and (".go:" in line or "panic:" in line or line.startswith("SETUP_COUNTERS")):
            row["errors"].append(line.strip())
        elif line.startswith("END "):
            if not row:
                raise ValueError("unexpected END")
            _, rep, case, mode, code = line.split()
            if (int(rep), case, mode) != (row["rep"], row["case"], row["mode"]):
                raise ValueError("END does not match BEGIN")
            row["exit"] = int(code)
            row["sockets"] = row["n"] if mode == "mptcp" else row["width"]
            if not row["exit"]:
                validate(row)
            rows.append(row)
            row = None
        elif line == "SUITE_DONE":
            finished = True
    if row or arm or not rows or not finished:
        raise ValueError(f"{path}: incomplete run")
    return rows


def validate(row):
    x = row["sample"]
    expected = dict(procs=8, carriers=row["sockets"], errors=0,
                    subflows=0 if row["mode"] == "wssmux" else row["sockets"],
                    window_s=int(row["duration"].removesuffix("s")))
    expected.update({k: row[k] for k in ("n", "size", "case", "mode")})
    for k, v in expected.items():
        if v != x[k]:
            raise ValueError(f"{k} expected {v}, got {x[k]}")
    if row["case"] == "download" and x.get("verified_bytes") != x["ops"] * row["size"]:
        raise ValueError("unverified download")
    prev = x["ops"]
    for ms in (100, 250, 500, 1000):
        hits = x[f"stalls_ge_{ms}ms"]
        if not 0 <= hits <= prev or bool(hits) != (x["max_ms"] >= ms):
            raise ValueError("inconsistent stalls")
        prev = hits
    if row["netem"]:
        if len(row["netem"]) != 2:
            raise ValueError("missing peer impairment")
        for i, line in enumerate(row["netem"]):
            loss = row["loss"]
            if loss == "0" and " loss " in line:
                raise ValueError("unexpected drops")
            if loss != "0" and f" loss {loss}% " not in line:
                raise ValueError("wrong loss")
            if not line.endswith(f"seed {row['rep']*113+52+523*i}"):
                raise ValueError("wrong seed")


def summarize(rows):
    by_group = defaultdict(list)
    keys = ("trial", "case", "mode", "n", "size", "duration", "rto_ms", "loss", "sockets")
    for row in rows:
        by_group[tuple(row[k] for k in keys)].append(row)
    result = []
    for identity, runs in by_group.items():
        if len({r["rep"] for r in runs}) != len(runs):
            raise ValueError("duplicate repetition")
        good = [r["sample"] for r in runs if r["exit"] == 0]
        metrics = {}
        if len(good) >= 3:
            for k, val in good[0].items():
                if type(val) in (float, int) and all(k in x for x in good):
                    metrics[k] = median(x[k] for x in good)
        result.append(dict(zip(keys, identity), attempts=len(runs), successes=len(good),
                           medians=metrics, maxima_ms=[x["max_ms"] for x in good],
                           rates_Mbps=[x["Mbps"] for x in good],
                           stalls500=sum(x["stalls_ge_500ms"] for x in good),
                           stalls1000=sum(x["stalls_ge_1000ms"] for x in good)))
    return result


def main(out, *logs):
    rows = [r for f in logs for r in parse(f)]
    out.mkdir(parents=True, exist_ok=True)
    for name, value in [("runs", rows), ("summary", summarize(rows))]:
        (out / (name + ".json")).write_bytes((json.dumps(value, indent=2) + "\n").encode())
    print(len(rows), "attempts,", sum(r["exit"] != 0 for r in rows), "failed")


if __name__ == "__main__":
    if len(sys.argv) < 3:
        raise SystemExit("usage: loss_report.py OUTPUT_DIR LOG [...]")
    main(*map(Path, sys.argv[1:]))
