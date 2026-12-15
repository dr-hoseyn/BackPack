"""Run two already-built network test binaries, preserving every raw sample."""
import argparse
import csv
import os
from pathlib import Path
import re
import statistics
import subprocess


def run(binary, dest, mode, pattern):
    env = dict(os.environ, BP_WSSMUX_AUDIT="1", BP_AUDIT_SHAPED="0",
               BP_WSSMUX_FAST_LAN=str(int(mode == "lan")),
               BP_WSSMUX_BATCH=str(int(mode == "batch")),
               BP_AUDIT_UNALIGNED=str(int(mode == "unaligned")))
    with dest.open("x") as log:
        subprocess.run([str(binary.resolve()), "-test.run", pattern,
                        "-test.timeout", "100s", "-test.v"],
                       env=env, stdout=log, stderr=subprocess.STDOUT,
                       timeout=120, check=True)


def collect(directory):
    rows = []
    for path in sorted(directory.glob("*.log")):
        data = path.read_text()
        if not data.strip().endswith("PASS"):
            raise ValueError(f"incomplete run in {path}")
        cases = data.split("=== RUN   TestWSSMuxAudit/")[1:]
        if not cases:
            raise ValueError(f"no audit cases in {path}")
        for case in cases:
            name = case.splitlines()[0]
            text = case.split("--- PASS")[0]
            parts = [text] if name != "idle" else [
                line for line in text.splitlines() if "RES name=" in line]
            for part in parts:
                label = name if name != "idle" else "idle-" + part.split("name=")[1].split()[0]
                metrics = {k: float(v) for k, v in re.findall(r"(\w+)=([\d.]+)", part)}
                rows.append(dict(file=path.name, name=label, **metrics))
    columns = list(dict.fromkeys(key for row in rows for key in row))
    with (directory / "pairs.csv").open("x", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    groups = {}
    for row in rows:
        mode = row["file"].split(".")[0].rstrip("0123456789")
        groups.setdefault((mode, row["name"]), []).append(row)
    with (directory / "medians.csv").open("x", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=["variant", "name"] + columns[2:])
        writer.writeheader()
        for (mode, name), samples in groups.items():
            metrics = {k: statistics.median(s[k] for s in samples)
                       for k in columns[2:] if k in samples[0]}
            writer.writerow(dict(variant=mode, name=name, **metrics))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--mixed-pairs", type=int, default=0,
                        help="run only short and sustained mixed workloads, candidate first on odd pairs")
    parser.add_argument("--lan-pairs", type=int, default=0,
                        help="compare ordinary and fast LAN modes, pass the same updated binary twice")
    parser.add_argument("--revision-pairs", type=int, default=0,
                        help="compare two fast LAN revisions using the same audit harness")
    parser.add_argument("--eight-pairs", type=int, default=0,
                        help="compare short and sustained eight-stream LAN transfers plus churn")
    parser.add_argument("--earlier-lan", type=Path,
                        help="include a third, older LAN binary with --revision-pairs")
    args = parser.parse_args()
    counts = (args.mixed_pairs, args.lan_pairs, args.revision_pairs, args.eight_pairs)
    if min(counts) < 0 or sum(n > 0 for n in counts) > 1:
        parser.error("choose a single nonnegative pair count")
    if args.lan_pairs and args.baseline.resolve() != args.candidate.resolve():
        parser.error("--lan-pairs needs the same binary for both modes")
    if args.earlier_lan and not args.revision_pairs:
        parser.error("--earlier-lan requires --revision-pairs")
    args.output.mkdir()
    if args.earlier_lan or args.eight_pairs:
        binaries = {"c": args.baseline, "n": args.candidate}
        pattern = "duplex-262144-8|bulk8|churn"
        if args.earlier_lan:
            binaries = {"b": args.earlier_lan, **binaries}
            pattern = "duplex-262144-[148]|mixed|sustained|shared8|churn"
        for i in range(args.revision_pairs or args.eight_pairs):
            keys = list(binaries)
            offset = (i // 2) % 3 if args.earlier_lan else 0
            order = keys[offset:] + keys[:offset]
            for key in (reversed(order) if i % 2 else order):
                run(binaries[key], args.output / f"{key}{i+1}.log", "lan",
                    f"^TestWSSMuxAudit/({pattern})$")
        collect(args.output)
        raise SystemExit
    if args.revision_pairs:
        for i in range(1, args.revision_pairs + 1):
            for key in ("bc" if i % 2 else "cb"):
                binary = args.baseline if key == "b" else args.candidate
                run(binary, args.output / f"{key}{i}.log", "lan",
                    "^TestWSSMuxAudit/(duplex-64-4|duplex-262144-[148]|mixed|sustained|churn)$")
        collect(args.output)
        raise SystemExit
    if args.lan_pairs:
        for i in range(1, args.lan_pairs + 1):
            for mode in (("std", "lan") if i % 2 else ("lan", "std")):
                run(args.candidate, args.output / f"{mode}{i}.log", mode,
                    "^TestWSSMuxAudit/(duplex-262144-[148]|mixed|sustained)$")
        collect(args.output)
        raise SystemExit
    if args.mixed_pairs:
        for i in range(1, args.mixed_pairs + 1):
            for key in ("cb" if i % 2 else "bc"):
                binary = args.baseline if key == "b" else args.candidate
                run(binary, args.output / f"{key}{i}.log", "standard",
                    "^TestWSSMuxAudit/(mixed|sustained)$")
        collect(args.output)
        raise SystemExit
    for i in range(1, 6):
        for key in ("bc" if i % 2 else "cb"):
            binary = args.baseline if key == "b" else args.candidate
            run(binary, args.output / f"{key}{i}.log", "standard",
                "^TestWSSMuxAudit/(duplex|mixed|churn|idle)")
    for i in range(1, 4):
        for mode in ("batch", "unaligned", "standard"):
            run(args.candidate, args.output / f"{mode}{i}.log", mode,
                "^TestWSSMuxAudit/(duplex-262144-4|mixed)$")
    collect(args.output)
