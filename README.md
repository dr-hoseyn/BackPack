# BackPack PR 317 benchmark evidence

This data-only snapshot accompanies [PR 317](https://github.com/dr-hoseyn/BackPack/pull/317).
The historical directory holds the twelve JSON exports from 115d6460,
with their original SHA-256 hashes. The controlled directory holds the
isolated eight-vCPU CUBIC comparisons. Run python analyze.py
there to regenerate trials.json and medians.json from the measurement
logs. Logs retain attempts, link shaping, socket checks and measured
results. Guest metadata and interface listings are omitted.
Digest transactions are recorded per direction in trials.json.
These local tests cannot confirm physical path diversity or WAN recovery.
