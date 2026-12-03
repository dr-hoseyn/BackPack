"""Summarize test events and enforce the existing coverage gates."""
import collections
import json
import os
from pathlib import Path
import sys


PACKAGE_FLOORS = {
    "internal/tunnel/l3": 60,
    "internal/tunnel/chain": 80,
    "internal/control": 50,
    "internal/cli": 60,
    "internal/node": 40,
    "internal/metrics": 60,
    "internal/menu": 25,
    "internal/server/transport": 85,
    "internal/client/transport": 83,
    "internal/controlwire": 95,
    "internal/utils/acceptloop": 90,
    "internal/manage/tunnelspec": 70,
    "internal/manage/host": 60,
    "internal/manage/health": 40,
}


def summarize(lines):
    counts = collections.Counter()
    failures = set()
    slow = []
    package_output = collections.defaultdict(lambda: collections.deque(maxlen=50))
    logs = collections.defaultdict(lambda: collections.deque(maxlen=60))
    for line in lines:
        event = json.loads(line)
        action = event["Action"]
        pkg = event.get("Package", "")
        test = event.get("Test")
        if action in ("build-output", "build-fail"):
            if event.get("Output"):
                print(event["Output"], end="")
        elif action == "output":
            output = event["Output"]
            if test:
                logs[pkg, test].append(output)
            else:
                package_output[pkg].append(output)
                if "(cached)" in output:
                    counts["cached packages"] += 1
        elif test and action in ("pass", "fail", "skip"):
            counts[action] += 1
            if action == "fail":
                print(f"--- {pkg} {test} ---")
                print("".join(logs[pkg, test]), end="")
            logs.pop((pkg, test), None)
        elif action in ("pass", "fail", "skip"):
            if action == "fail":
                failures.add(pkg)
            if "Elapsed" in event:
                slow.append((event["Elapsed"], pkg))
    for pkg in sorted(failures):
        print(f"--- {pkg} ---")
        print("".join(package_output[pkg]), end="")
        # A panic can end the package before the test emits its fail event.
        for (owner, _), output in logs.items():
            if owner == pkg:
                print("".join(output), end="")
    return [
        f"Test events (including subtests): {counts['pass']} pass, "
        f"{counts['fail']} fail, {counts['skip']} skip. "
        f"Cached package results: {counts['cached packages']}.",
        *(f"- {pkg}: {seconds:.2f} s" for seconds, pkg in sorted(slow, reverse=True)[:8]),
    ]


def coverage(directory, module):
    functions = collections.defaultdict(list)
    total = None
    for line in (directory / "coverage-functions.txt").read_text().splitlines():
        location, _, percent = line.split()
        pct = float(percent.rstrip("%"))
        if location == "total:":
            total = pct
        else:
            pkg = location.rsplit("/", 1)[0].removeprefix(module + "/")
            functions[pkg].append(pct)
    if total is None:
        raise ValueError("coverage report has no total")

    statements = collections.Counter()
    covered = collections.Counter()
    with (directory / "coverage.out").open() as profile:
        if profile.readline().strip() != "mode: set":
            raise ValueError("expected a Go set-mode coverage profile")
        # A package instrumented in two test binaries can emit a block twice.
        blocks = {}
        for line in profile:
            location, size, hits = line.split()
            size, hits = int(size), int(hits)
            previous_size, previous_hits = blocks.get(location, (size, 0))
            if previous_size != size:
                raise ValueError(f"inconsistent statement count for {location}")
            blocks[location] = size, max(hits, previous_hits)
        for location, (size, hits) in blocks.items():
            pkg = location.rsplit("/", 1)[0].removeprefix(module + "/")
            statements[pkg] += size
            if hits:
                covered[pkg] += size
    with (directory / "coverage-packages.tsv").open("w") as report:
        report.write("package\tcovered_statements\ttotal_statements\tstatement_percent\n")
        for pkg, size in sorted(statements.items()):
            if size:
                report.write(f"{pkg}\t{covered[pkg]}\t{size}\t{100 * covered[pkg] / size:.2f}\n")

    messages = [f"Total statement coverage: {total:.1f}% (floor 50%)."]
    failed = total < 50
    for pkg, floor in PACKAGE_FLOORS.items():
        values = functions[pkg]
        average = round(sum(values) / len(values), 1) if values else 0
        messages.append(f"- {pkg}: {average:.1f}% function mean (floor {floor}%).")
        failed |= average < floor
    return messages, failed


def main():
    mode, location, *args = sys.argv[1:]
    if mode == "tests":
        with open(location, encoding="utf-8") as events:
            messages, failed = summarize(events), False
    elif mode == "coverage":
        messages, failed = coverage(Path(location), args[0])
    else:
        raise ValueError(f"unknown report mode {mode}")
    message = "\n".join(messages) + "\n"
    print(message, end="")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as output:
            output.write(message + "\n")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
