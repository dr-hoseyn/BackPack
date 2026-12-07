#!/usr/bin/env python3
"""Build an opt-in overlay for the pinned Go TLS and uTLS sources."""

import json
from pathlib import Path
import sys

tool = Path(__file__).parent
work, *roots = map(Path, sys.argv[1:])
overlay = {}
for root, name in zip(roots, ("tls", "utls"), strict=True):
    source = root / "conn.go"
    text = source.read_text()
    before = "\t\tif _, err := c.write(outBuf); err != nil {\n\t\t\treturn n, err\n\t\t}\n"
    if text.count(before) != 1 or text.count('\n\t"net"\n') != 1:
        raise ValueError(f"{source}: changed TLS transmit loop")
    text = text.replace('\n\t"net"\n', '\n\t"net"\n\t"os"\n') if '\n\t"os"\n' not in text else text
    addition = """		firstLen := len(outBuf)
		if m == maxPlaintext && len(data) > m && len(data)-m <= 512 {
			tail := data[m:]
			if records, ok := c.readyWriteTail(typ, outBuf, tail); ok {
				outBuf = records
				written, err := c.readySubmit(firstLen, records)
				return n + readyPlaintextAccepted(written, firstLen, len(records), m, len(tail)), err
			}
		}
"""
    text = text.replace(before, addition + before)
    destination = work / f"{name}-conn.go"
    destination.write_text(text + "\n" + (tool / "tls-experiment.go.txt").read_text())
    test = work / f"{name}-ready_test.go"
    test.write_text((tool / "tls-experiment_test.go.txt").read_text())
    test_source = root / "backpack_ready_experiment_test.go"
    if name == "utls":
        source.write_text(destination.read_text())
        test_source.write_text(test.read_text())
    else:
        overlay[str(source)] = str(destination)
        overlay[str(test_source)] = str(test)
(work / "overlay.json").write_text(json.dumps({"Replace": overlay}))
