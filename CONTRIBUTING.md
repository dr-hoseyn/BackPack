# Contributing

## Before anything else: the licence

Backpack is **AGPL-3.0**, and `NOTICE` records that part of the data plane
derives from prior AGPL/GPL work. That has three consequences worth knowing
before you write anything:

- The project cannot be relicensed, by anyone, including its maintainer.
- AGPL §13 applies: if you run a modified version as a network service, the
  people using it are entitled to your source.
- `NOTICE` carries two additional terms permitted by AGPL §7. They ask that the
  attribution line be kept, and they decline to license the name. `TRADEMARK.md`
  says exactly what that covers — in short: **fork freely, rename if you
  redistribute**, and nominative use ("compatible with Backpack") is always
  fine.

You keep the copyright on what you write. There is no CLA.

## Testing

Use Linux with the Go version in `go.mod`, Bash, GNU Make and Python 3.
Only use a disposable Linux environment for integration fixtures that touch
`/etc/backpack` or create network namespaces.

- `make test-fast` checks formatting, the module cache, vet, executable
  compilation and short tests for every package outside the dedicated E2E suite.
- `make test-audit` runs pinned Staticcheck and govulncheck. The vulnerability
  database is fetched at scan time.
- `make test-test`, `make test-race` and `make test-coverage` run the full project.
  `make check` runs these together with the fast checks and audit.
- `make test-fuzz` runs bounded fuzz sessions. Run `FUZZ_TIME=30s make test-fuzz`
  for the scheduled CI budgets.
- `make test-bench` records five samples per benchmark and an L3 CPU and memory
  profile. `make test-soak` runs 120 seconds of loopback connection churn and
  reports resource trends, payload throughput and latency percentiles.

`bash tools/testing/check.sh <tier>` runs the same commands without Make.
Reports go to `dist/test-results`. Set `TEST_OUTPUT_DIR` to choose another path.
Coverage includes statements reached across package boundaries via
`-coverpkg=./...`. The coverage report lists statement coverage by package and
retains the established function-mean gates.

See [the testing guide](docs/testing.md) for the workflow, Linux fixtures and
benchmark comparison procedure.

## How this codebase is written, and why it will look unusual

**The comments carry the institutional memory.** They say what was tried, what
it cost, and why the obvious alternative is wrong. Several bugs in this project
were found *because* a comment stated an invariant precisely enough to check.

When you change something that a comment explains, change the comment. When you
fix a bug, write down what it did — not "fixed nil check" but what a person
saw: which message, which screen, what they concluded from it. The next person
to read that code is usually trying to work out why it is the way it is.

**Tests are named after the behaviour, not the function.**
`TestAPairingThatIsNeverAnsweredTimesOutAndGivesBackItsSlot`, not `TestRun`. A
test's name should tell you what capability exists.

**A guard that scans source is a legitimate test here.** Several exist —
`TestEveryConfigKeyReachesCodeThatActsOnIt`,
`TestEveryPairingLoopTimesOutAndCleansUpOnShutdown`. They catch the class of bug
this codebase actually produces: a feature wired on one side only. Three unwired
entry points were found by hand before the last of those existed.

## Things to know before you touch them

- **Both ends must match.** Dozens of settings are paired, and a mismatch
  produces the worst failure this system has: the tunnel comes up, reports
  itself connected, and carries nothing. If you add a setting that both ends
  read, add it to the peer mirror and say so in the docs.
- **The data path is `internal/tunnel/l3`, `internal/server/transport`,
  `internal/client/transport` and `internal/utils/handlers`.** It has allocation
  budgets and benchmark gates. A change there that adds an allocation per packet
  fails the build, deliberately.
- **`config/` is the public API.** Everything else is `internal/` and free to
  move. A new `toml:` key must be read by something, and a test proves it.
- **Never break the wire without a plan.** `internal/e2e/wirecompat_test.go`
  runs the previous release against this one in both directions. Protocol
  version negotiation exists (`internal/tunnel/l3/version.go`); use it.

## Opening a change

- One thing per pull request. A refactor and a fix in one branch is a branch
  nobody can review.
- Say what a user would have seen before your change and what they see after.
- New behaviour comes with a test at a public seam. Not a test of the function
  you wrote — a test of the thing a user can now do.
- Structural changes go in one sub-package or one transport at a time, never as
  one sweep. `internal/manage` was split that way on purpose; see
  `internal/manage/core/doc.go` for the layers and why each seam was cut where
  it was.

## Reporting a security issue

Do not open an issue. See `SECURITY.md`.
