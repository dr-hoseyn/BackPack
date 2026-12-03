# BackPack repository test audit

Baseline `12fe4e4e` is the published main branch of the fork named in the task.
The checkout had one Go module, 69 Linux package paths including the
test-only E2E package, 654 Linux-selected test files and 2,444 named test
functions excluding `TestMain`. The latter is a source inventory. It includes
tests that may be skipped on a particular runner and excludes subtests.
The package map records representative checks and candidate cases for
follow-up. Some cases already have partial coverage through a different
package or a platform-specific job. Package coverage measurements use the CI
artifact `coverage-packages.tsv`.

## Findings and changes

- The baseline full CI had independent plain, race and coverage jobs. Their
  longest package was `internal/manage` under race instrumentation at 647 s.
  Dedicated live Connection Test jobs performed independent path variants
  serially. Parallel matrices now isolate managed IPv4 and IPv6 and the three
  live path groups. Existing aggregate job names still report the combined result.
- The baseline race failure came from the released ephemeral port in
  `TestHTTPSPreflightCancellationClosesSilentPeer`. The updated test waits
  for actual handshake bytes, cancels and waits for both ends. The separate
  refusal case targets port zero, which listeners cannot keep reserved.
- The E2E harness had three copies of server/client startup and closed only
  the listening socket for echo fixtures. It now reuses the same pair setup,
  and its cleanup closes active accepted sockets and joins the workers.
  A fixture test verifies EOF on an already accepted connection.
- The resource soak previously required some traffic success but checked
  only the length of individual echoed payloads. It now compares content,
  joins load workers and measures steady-state throughput, sampled delay
  percentiles and heap size alongside the existing resource trend gates.
- Coverage invoked `go tool cover -func` once for total and again for every
  per-package floor. The new report parses the function output once, keeps
  all the existing gates, and publishes statement-weighted coverage by package.
- Fast validation includes compile, formatting, dependency integrity and
  short tests. Full tests remain across all packages in normal, race and
  coverage modes. Staticcheck, govulncheck and the primary workflow actions
  use pinned versions. Short fuzzing remains in ordinary CI, with longer
  fuzzing, repeated benchmarks and sustained load in the performance workflow.
- Added a TOML round-trip fuzz invariant for reverse peer fields and a
  command-level release signing test for exact tag and checksum binding.
- The public CLI surface has subprocess, helper, compatibility and install
  checks. The module root, release-key generator, mutation driver and config
  reference generator still have no direct tests. Engine tests and performance
  thresholds are primarily Linux-specific. Windows builds at baseline fail
  in `internal/manage/core`, `internal/server/transport` and `internal/client`
  and remain outside the project's supported binary matrix.

## Recorded results

### GitHub Actions

[Baseline CI on `12fe4e4e`](https://github.com/dr-hoseyn/BackPack/actions/runs/47125538286)
took **18m 50s** wall time, including runner queueing. The plain test step took
623 s, the race step 678 s, the coverage step 648 s, and the seven-architecture
cross-build and packaging step 163 s. The managed HTTPS job took 522 s and
the serial Connection Test path job took 739 s. All 18 jobs that used
setup-go logged a cache archive hit. The baseline coverage gate reported
63.8% statement coverage. The observed race-job failure was the TLS test
described above. The baseline run did not retain per-test JSON or the raw
coverage profile, so exact test cardinality and statement-weighted coverage
by package cannot be reconstructed for that hosted run.

[Branch CI with the performance tier enabled](https://github.com/dr-hoseyn/BackPack/actions/runs/47216448311)
was still queued when this report was recorded. Hosted after timings,
full-suite test counts, the Linux coverage profile, and runner cache results
are pending. The older job durations and the local sample below measure
different environments. An estimate of full CI speedup from file-level
changes would not be a measured result.

### Local comparison

Both revisions used Go 1.26.11 on the same Windows amd64 host. With the module
and build caches populated, the median of two Linux/amd64 cross-builds
(`go build ./...`) went from **2.71 s to 2.44 s**. These samples exclude the
first build of each worktree.

Three uncached Go test invocations per revision covered `config`,
`internal/carrier`, `internal/controlwire`, `internal/metrics`,
`internal/nativeudp`, `internal/testport` and `internal/utils/acceptloop`.
All invocations passed.

- Short-test median · 10.93 s before and 10.20 s after.
- Short-test race median · 16.28 s before and 14.90 s after.
- Short-test coverage median · 10.28 s before and 10.91 s after.
- A separate instrumented pass counted 121 then 125 passing test events,
  with four skip events on each revision. The additional events are the
  fuzz target and its seeds.
- In the same instrumented sample, total statement coverage was 75.7%
  before and 75.6% after. The only difference was one covered statement
  in `internal/carrier` (283/357 then 282/357). Its source and tests are
  identical between revisions. The six other measured packages matched.

The recorded times varied across repeats, including one 27 s plain-test
sample. Treat the local medians as spot checks. The production Go source is
identical across the revisions, and these timings do not establish an
application performance change.

### Other verification

- Linux/amd64 cross-build, vet, Staticcheck, module integrity, and test-binary
  compilation for `internal/manage` and `internal/e2e` passed locally.
- The TOML fuzz target passed 15 seconds of local fuzzing.
  Configuration and release-signing suites passed under the Windows race detector.
- Workflow lint, Bash syntax and the test/coverage report path were checked.
  The partial coverage profile produced a per-package TSV and failed the
  full-project gates as expected.
- The live Go vulnerability database returned HTTP 403 for one advisory.
  The official bulk database snapshot dated 2026-11-24 scanned successfully
  for Linux with no vulnerability reported in that snapshot.
- Five samples were recorded for each of 12 subcases of native UDP,
  L3 round-trip, relay buffers and datagram receive buffering on Windows.
  All 12 preserved their allocation counts. For example, the full-MTU
  L3 benchmark measured 2,361 ns/op before and 2,283 ns/op after, with
  32 bytes and two allocations/op on both revisions. CPU and heap profiles
  were generated for the L3 benchmark.
- The baseline and revised trees contain the same named tests and
  benchmarks, plus four test functions and one fuzz target on the branch.
  One of the new test functions is a subprocess fixture. The remaining
  validation depends on a hosted Linux runner for the complete race and
  coverage suites, live network paths, and sustained-load latency and
  resource results. An isolated local Linux VM could not start on this host.

## Package map

- **`.`** · Executable entry point and command dispatch. **0** Linux test files at baseline. Examples or indirect checks. Release interoperability, installer and CLI suites. Next case. Binary smoke: invalid invocation, version and check-config exit conventions. Validation. CLI.
- **`cmd`** · Engine configuration, reload and startup. **13** Linux test files at baseline. Examples or indirect checks. `TestFallbackConfigNormalizesIPv6AndRejectsMalformedBackups`, `TestAWGHealthSnapshotsExcludeDeviceConsumption`. Next case. Restart during a partially-written replacement configuration. Validation. loopback.
- **`config`** · TOML schema, defaults and compatibility. **5** Linux test files at baseline · after 6. Examples or indirect checks. `TestLegacyWebKeysAreInertWhenOldConfigurationsAreLoaded`, `TestKCPDefaultMTUAllowsForFEC`. Next case. Mixed legacy/new config round trips and fallback ordering across serialization. Validation. fuzz.
- **`internal/alerthist`** · Alert event persistence. **1** Linux test files at baseline. Examples or indirect checks. `TestRecordAndLoad`, `TestQuietPassDoesNotRewrite`. Next case. Interrupted write and recovery with a retained prior history. Validation. filesystem.
- **`internal/amneziawg`** · AmneziaWG config and engine. **3** Linux test files at baseline. Examples or indirect checks. `TestAmneziaWGPairHasIndependentIdentitiesAndBoundedRoutes`, `TestAmneziaWGRejectsDangerousAndIncompatibleConfiguration`. Next case. Clean up partial setup after a failed TUN or route operation. Validation. Linux live.
- **`internal/app`** · Versioning, atomic files, signatures and platform paths. **14** Linux test files at baseline. Examples or indirect checks. `TestAnARMBuildAsksForItsOwnVariant`, `TestEveryArchitectureBuiltIsAlsoPublished`. Next case. File replacement failure and release asset metadata across all ARM variants. Validation. filesystem.
- **`internal/carrier`** · TLS, gRPC and SSH stream carrier plumbing. **3** Linux test files at baseline. Examples or indirect checks. `TestCarrierCancellationAtHandoffReturnsNoConnection`, `TestSSHCarrierPinsTheHostAndForwardsOnlyToTheRelay`. Next case. Concurrent stream close during authenticated handoff. Validation. loopback.
- **`internal/carrierdiag`** · Carrier probe outcomes and trust. **1** Linux test files at baseline. Examples or indirect checks. `TestSilentUDPOnlyReportsObservation`, `TestQUICRequiresTrustedCertificateAndMatchingName`. Next case. Timeout classification with a slow accepted peer. Validation. loopback.
- **`internal/cli`** · Command parsing, JSON and scriptable output. **6** Linux test files at baseline. Examples or indirect checks. `TestUnknownAndMissingCommandsSayWhatIsAvailable`, `TestHelpIsNotAnError`. Next case. Real binary errors across stdout, stderr and exit status. Validation. CLI.
- **`internal/client`** · Reverse client generation and transport dispatch. **3** Linux test files at baseline. Examples or indirect checks. `TestEveryTransportStarts`, `TestTheKcpCarriersAreDistinguished`. Next case. Repeated generation stop/restart while authentication is pending. Validation. loopback.
- **`internal/client/transport`** · Reverse client handshakes, pools and forwarding. **33** Linux test files at baseline. Examples or indirect checks. `TestEachStreamOnASessionReachesTheBackendItNames`, `TestARefusedBackendClosesTheUsersConnection`. Next case. Long reconnect churn under backpressure across carrier families. Validation. loopback + benchmark.
- **`internal/control`** · Fleet drift, job state and reconciliation. **3** Linux test files at baseline. Examples or indirect checks. `TestAFleetThatMatchesReportsNothing`, `TestATunnelThatWasDeletedOnTheMachineIsFound`. Next case. Restart during a partially recorded rollout across unavailable peers. Validation. filesystem + integration.
- **`internal/controlwire`** · Framed control messages. **1** Linux test files at baseline. Examples or indirect checks. `TestASignalCrossesEitherCarrierIntact`, `TestAnAbsentChannelIsAnErrorNotAPanic`. Next case. Truncated frame at the exact allowed size boundary. Validation. loopback + fuzz candidate.
- **`internal/debugserver`** · Bounded loopback pprof serving. **1** Linux test files at baseline. Examples or indirect checks. `TestCancellationReleasesThePortForTheNextGeneration`, `TestOnlyProfilingHandlersAreServed`. Next case. Concurrent cancellation while a profiling request is in flight. Validation. loopback.
- **`internal/e2e`** · Real client/server/backend matrix and recovery. **67** Linux test files at baseline. Examples or indirect checks. `TestAdaptiveNativeUDPRecoversTheSameFlowAcrossHysteria2AndTUIC`, `TestManagedShortResumeResources`. Next case. Repeated mixed-transport load with deterministic timing and resource sampling. Validation. loopback + Linux live + benchmark.
- **`internal/enginectl`** · Local control endpoint and readiness. **2** Linux test files at baseline. Examples or indirect checks. `TestContextEndsAStatusRequestToAStalledEngine`, `TestTheEngineAnswersWhatItIsDoing`. Next case. Cancellation just before an accepted request is processed. Validation. loopback.
- **`internal/geo`** · Geolocation cache and provider lookup. **2** Linux test files at baseline. Examples or indirect checks. `TestAnEmptyOrUnknownAddressIsNotLookedUp`, `TestACachedAnswerIsReusedWithoutAProvider`. Next case. Burst of simultaneous misses with upstream rate limiting. Validation. loopback.
- **`internal/httpcarrier`** · HTTP carriers, trust and stream relay. **4** Linux test files at baseline. Examples or indirect checks. `TestCarriersTransferConcurrentStreamsAndDirectionalEOF`, `TestTrustTunnelFallsBackWhenUDPHasNoServer`. Next case. Half-close under a blocked peer and disconnect during reuse. Validation. loopback + live helpers.
- **`internal/localproxy`** · Local SOCKS and HTTP client fixtures. **2** Linux test files at baseline. Examples or indirect checks. `TestSocks5ProxyNoAuth`, `TestHTTPProxyConnect`. Next case. Failed handshake teardown while clients are queued. Validation. loopback.
- **`internal/manage`** · Deployment, Connection Test, share links and lifecycle. **110** Linux test files at baseline. Examples or indirect checks. `TestACMEDomainIsWrittenToConfig`, `TestSelfSignedConfigHasNoACMEKeys`. Next case. Fixture isolation from host-global state and independent path failure diagnosis. Validation. filesystem + Linux live.
- **`internal/manage/backup`** · Backup, restore and validation. **7** Linux test files at baseline. Examples or indirect checks. `TestConcurrentBackupsKeepTheirOwnContents`, `TestBackupRetentionUsesTheNewestPublishedArchives`. Next case. Interrupted destination publication with old backup still readable. Validation. filesystem.
- **`internal/manage/core`** · Private state, locks and service management. **11** Linux test files at baseline. Examples or indirect checks. `TestEditLockSerializesIndependentFileHandles`, `TestRenameLockReleasesSourceWhenDestinationIsBusy`. Next case. Systemd job timeout and lock release across competing commands. Validation. Linux integration.
- **`internal/manage/health`** · Watchdog and tunnel health classification. **13** Linux test files at baseline. Examples or indirect checks. `TestDatagramTransportsAreRecognised`, `TestDatagramServerIsNotReportedOffline`. Next case. Transient failures during concurrent generation replacement. Validation. loopback.
- **`internal/manage/host`** · Host, address, port and certificate inspection. **7** Linux test files at baseline. Examples or indirect checks. `TestTunnelPortChecksUseTheActualListenerProtocol`, `TestCLIHostChecksReadConfiguredTunnelBindings`. Next case. Address changes between discovery and the first bind. Validation. Linux live.
- **`internal/manage/spec`** · Transport semantics and endpoint parsing. **1** Linux test files at baseline. Examples or indirect checks. `TestWhatIsCarriedInDatagrams`, `TestTheTransportFamilies`. Next case. Mixed-family endpoint and forwarded-port grammar boundaries. Validation. fuzz candidate.
- **`internal/manage/tunnelspec`** · Build, load and revert tunnel configs. **9** Linux test files at baseline. Examples or indirect checks. `TestASupersededConfigIsKept`, `TestTheHistoryIsNewestFirstAndBounded`. Next case. Write failure after a successful peer-side edit. Validation. filesystem.
- **`internal/masqueh2`** · HTTP/2 capsules and UDP CONNECT. **3** Linux test files at baseline. Examples or indirect checks. `TestChangingWriteDeadlineInterruptsAnAlreadyBlockedCapsule`, `TestCancelledCapsuleCannotWaitBehindAnotherWriterForever`. Next case. Fragmented, bounded capsule receive during context cancellation. Validation. loopback + fuzz candidate.
- **`internal/menu`** · Operator menu dispatch and labels. **2** Linux test files at baseline. Examples or indirect checks. `TestAlertSummarySaysWhenNothingIsWatched`, `TestAlertSummaryNamesEveryThresholdThatIsOn`. Next case. Failed action returns to the correct menu without stale state. Validation. terminal.
- **`internal/metrics`** · Live counters and runtime metrics. **7** Linux test files at baseline. Examples or indirect checks. `TestConcurrentTrafficIsExactWhileRelaysRemainOpen`, `TestReadsAreInboundAndWritesAreOutbound`. Next case. Concurrent snapshots while multiple transports retire. Validation. unit + benchmark.
- **`internal/monitor`** · Worker supervision and restart control. **1** Linux test files at baseline. Examples or indirect checks. `TestAPanickingJobIsRestarted`, `TestAJobThatAlwaysPanicsIsEventuallyLeftDown`. Next case. Repeated cancellation racing backoff expiry. Validation. unit.
- **`internal/nativeudp`** · Authenticated native UDP forwarding. **11** Linux test files at baseline. Examples or indirect checks. `BenchmarkNativeUDPEncryptedSend`, `TestNativeUDPSteadySendKeepsOnlyCipherNonceAllocations`. Next case. Memory and FD retention under mixed-size bidirectional load. Validation. loopback + benchmark.
- **`internal/node`** · Node SSH RPC, seals and rollout. **9** Linux test files at baseline. Examples or indirect checks. `TestMovingAServerNeedsItsPasswordAgain`, `TestThePanelAndARealFarSideAgreeOnTheWire`. Next case. Interrupted recovery across mixed peer versions. Validation. loopback + integration.
- **`internal/optimize`** · Host tuning and restoration. **5** Linux test files at baseline. Examples or indirect checks. `TestWasAppliedFollowsTheFileOptimizeOwns`, `TestHighConcurrencyRealLoopbackCapacity`. Next case. Partial sysctl application and rollback on a real host sandbox. Validation. Linux live.
- **`internal/pathprobe`** · Authenticated path and payload verification. **2** Linux test files at baseline. Examples or indirect checks. `TestAuthenticationSurvivesSubsequentPayloadFailure`, `TestPathProbeVerifiesBothPayloadDirectionsWithoutClaimingAControlChannel`. Next case. Disconnect between the directions of a bidirectional probe. Validation. loopback.
- **`internal/schedule`** · Cron parsing and updates. **4** Linux test files at baseline. Examples or indirect checks. `TestAnEmptyCrontabIsToldApartFromOneThatCouldNotBeRead`, `TestCronMarkerMatchesOnlyTheTrailingTagOnAJob`. Next case. Interrupted concurrent write with an existing valid schedule. Validation. filesystem.
- **`internal/server`** · Server generations and shared listener ownership. **1** Linux test files at baseline. Examples or indirect checks. `TestEveryTransportStarts`, `TestCancellingATransportReleasesItsPorts`. Next case. Repeated multi-carrier port ownership handoff. Validation. loopback.
- **`internal/server/transport`** · Server auth, admission, pairing and forwarding. **54** Linux test files at baseline. Examples or indirect checks. `TestPoolConnectionAdmittedFromADifferentAddress`, `TestPoolConnectionWithWrongNonceRefused`. Next case. Mixed flow ages and carrier rotation under prolonged pressure. Validation. loopback + benchmark.
- **`internal/shorthttps`** · Resumable short HTTPS streams. **2** Linux test files at baseline. Examples or indirect checks. `TestInitializationPairsPrivateIPTrustWithoutOverwritingExistingState`, `TestRetryKeepsOneTCPStreamAndPreservesDelayedHalfCloseReply`. Next case. Bounded replay retention during repeated interrupted resume. Validation. loopback + stress.
- **`internal/snispoof`** · TLS ClientHello construction. **1** Linux test files at baseline. Examples or indirect checks. `TestEveryHelloIsTheSameSize`, `TestTwoHellosDifferWhereTheyShould`. Next case. Boundary lengths and parser round trip. Validation. codec.
- **`internal/socks`** · SOCKS and HTTP proxy handshakes. **4** Linux test files at baseline. Examples or indirect checks. `TestHTTPProxyDialCancellationReleasesHandshake`, `TestSOCKSRejectsUnrepresentableRequestBeforeIO`. Next case. Short writes and partial reply under cancellation. Validation. loopback.
- **`internal/spooftest`** · Probe orchestration and parsing. **1** Linux test files at baseline. Examples or indirect checks. `TestExpandSpec`, `TestSpoofProbesRespectCancellation`. Next case. Partial results when a probe is cancelled between batches. Validation. unit + Linux live.
- **`internal/sysstat`** · Procfs statistics and sampling. **2** Linux test files at baseline. Examples or indirect checks. `TestCPUPercentOverActuallySamplesAWindow`, `TestCPUPercentOverRefusesAZeroWindow`. Next case. Malformed counters and unavailable procfs during sampling. Validation. Linux fixture.
- **`internal/telegram`** · Operator alerts, bot state and ownership. **10** Linux test files at baseline. Examples or indirect checks. `TestAlertFiresWhenThresholdCrossed`, `TestBelowThresholdIsSilent`. Next case. Concurrent network retries under shutdown and cooldown. Validation. loopback.
- **`internal/testhistory`** · Connection Test history and comparisons. **1** Linux test files at baseline. Examples or indirect checks. `TestQuickHistoryKeepsItsScopeAndDoesNotCountScreeningAsFailure`, `TestConcurrentRunsRemainDistinctAndHistoryRetentionIsBounded`. Next case. Interrupted history write concurrent with pruning. Validation. filesystem.
- **`internal/testport`** · Isolation of test port allocation. **1** Linux test files at baseline. Examples or indirect checks. `TestConcurrentBinariesStartInDifferentPlaces`, `TestFreeHandsOutDistinctPortsInRange`. Next case. Cross-process collision behavior when the port pool is nearly full. Validation. process.
- **`internal/traffic`** · Legacy traffic setting compatibility. **1** Linux test files at baseline. Examples or indirect checks. `TestLegacySnifferSettingsDoNotWriteUsageFiles`. Next case. Preserve expected behavior when old settings are supplied at CLI startup. Validation. CLI.
- **`internal/tui`** · TTY input, menus and terminal restoration. **3** Linux test files at baseline. Examples or indirect checks. `TestQuickTerminalFixture`, `TestQuickSpaceWorksWithoutEnterAndRestoresTerminal`. Next case. Terminal restore when a user interrupts a background operation. Validation. terminal.
- **`internal/tunhist`** · Tunnel activity history. **2** Linux test files at baseline. Examples or indirect checks. `TestHourlyBucketing`, `TestRingsAreTrimmed`. Next case. Interrupted write and hourly boundary under a clock jump. Validation. filesystem.
- **`internal/tunnel/adaptive`** · Managed adaptive paths and flow recovery. **6** Linux test files at baseline. Examples or indirect checks. `TestManagedPathConfigurationRejectsAmbiguousPairingAndUnsupportedCombinations`, `TestEconomyBackupPromotionRestoresFastProbes`. Next case. Repeated changes while an established flow is draining. Validation. loopback + live helpers.
- **`internal/tunnel/bridge`** · Bidirectional relay, EOF and cancellation. **3** Linux test files at baseline. Examples or indirect checks. `TestJoinCarriesBothWaysAndPassesTheEnd`, `TestJoinEndsWithItsContext`. Next case. Mixed splice/copy interruption at a half-close boundary. Validation. loopback + benchmark.
- **`internal/tunnel/chain`** · Transport fallback state machine. **2** Linux test files at baseline. Examples or indirect checks. `TestNewDropsBlanksAndDuplicates`, `TestSingleOnlyWhenThereIsNothingToFallBackTo`. Next case. Stop during exhaustion and scheduled recovery of all candidates. Validation. loopback.
- **`internal/tunnel/direct`** · Direct TCP/UDP forwarding and policy. **10** Linux test files at baseline. Examples or indirect checks. `TestAPortThatCannotBeBoundIsReported`, `TestFreePortIsFreeForUDPToo`. Next case. Live dual-stack listener restart with active UDP clients. Validation. loopback + Linux live.
- **`internal/tunnel/kernel`** · Kernel tunnel plans and ownership. **3** Linux test files at baseline. Examples or indirect checks. `TestEveryStandardMethodBuildsAPairedPlan`, `TestInvalidNativeSettingsCannotReachNetworkCommands`. Next case. Rollback isolation after each partial object creation stage. Validation. Linux live.
- **`internal/tunnel/l3`** · L3 sessions, packet pipe, FEC and multipath. **58** Linux test files at baseline. Examples or indirect checks. `TestSealingAPacketDoesNotAllocatePerPacket`, `TestOpeningAPacketDoesNotAllocatePerPacket`. Next case. Loss and churn while tracking per-flow memory and descriptors. Validation. Linux live + fuzz + benchmark.
- **`internal/tunnel/limits`** · Connection slots and pacing. **1** Linux test files at baseline. Examples or indirect checks. `TestUnlimitedIsNil`, `TestConnectionCap`. Next case. Concurrent limit updates at saturation. Validation. unit + benchmark.
- **`internal/tunnel/mssclamp`** · MSS rules linked to interface lifecycle. **1** Linux test files at baseline. Examples or indirect checks. `TestTheCommandLineIsWellFormed`, `TestAddAndDeleteMatchExactly`. Next case. Rule removal after link start fails on a disposable namespace. Validation. Linux live.
- **`internal/tunnel/naive`** · Managed carriers and helper process lifecycle. **11** Linux test files at baseline. Examples or indirect checks. `TestSingAdvancedRefusesIncompatibleOrPartialOptions`, `TestSingAdvancedOfficialGeckoAndECHTransfers`. Next case. Multiple helpers interrupted during partially completed startup. Validation. loopback + live helpers.
- **`internal/tunnel/portmap`** · Forward mapping parsing and expansion. **1** Linux test files at baseline. Examples or indirect checks. `TestExpandForwards`, `TestBarePortWithLocalHostStillTargetsThePeer`. Next case. Round-trip sparse ranges and malformed IPv6 mapping strings. Validation. fuzz candidate.
- **`internal/updatehealth`** · Update response validation and readiness probes. **1** Linux test files at baseline. Examples or indirect checks. `TestPolicyRefusesUnsafeOrAmbiguousConfiguration`, `TestPolicyLoadFailsClosedAndMissingPolicyIsOptional`. Next case. Cancellation while a replacement daemon is still recovering. Validation. loopback.
- **`internal/utils`** · Logging, generation signals and host utilities. **3** Linux test files at baseline. Examples or indirect checks. `TestJSONLoggerEmitsParsableLines`, `TestDefaultLoggerStaysHumanReadable`. Next case. Logger writes during concurrent shutdown. Validation. unit.
- **`internal/utils/acceptloop`** · Accept backoff and admission gates. **2** Linux test files at baseline. Examples or indirect checks. `TestAcceptBackoffStopsTheSpin`, `TestAcceptBackoffResetsOnSuccess`. Next case. High contention between releasing leases and admitting peers. Validation. unit.
- **`internal/utils/handlers`** · Relay copies, buffering and cancellation. **17** Linux test files at baseline. Examples or indirect checks. `TestAdaptiveRelayFramedReadsPreservePayloadAndGrowth`, `TestAdaptiveRelayFramedFailedWriteKeepsQueuedBytes`. Next case. Pool retention under prolonged mix of quiet and bulk streams. Validation. loopback + benchmark.
- **`internal/utils/network`** · Socket tuning, framing, protocol handshakes and resolvers. **82** Linux test files at baseline. Examples or indirect checks. `TestTheResponderBindsOnceAcrossGenerations`, `TestTheResponderAnswersFromTheCurrentManager`. Next case. Long-running cleanup under mixed socket I/O and network loss. Validation. Linux live + fuzz + benchmark.
- **`tools/configref`** · Generate the TOML reference. **0** Linux test files at baseline. Examples or indirect checks. Generated reference comparison in `config`. Next case. Isolated fixtures for added, commented and aliased fields. Validation. config integration.
- **`tools/mutate`** · Mutation testing driver. **0** Linux test files at baseline. Examples or indirect checks. Manual mutation harness. Next case. Command failure and working-tree restore in a scratch repo. Validation. process.
- **`tools/releasekey`** · Release key generation utility. **0** Linux test files at baseline. Examples or indirect checks. Manual generation and signature verifier tests elsewhere. Next case. Verify generated public/private keys agree and errors keep output private. Validation. process.
- **`tools/signsums`** · Sign release checksums with the selected tag. **0** Linux test files at baseline · after 1. Examples or indirect checks. Release workflow and `internal/manage` verification. Next case. Test invalid-key exit and unsigned local mode. Validation. process.
- **`tools/tunnelbench`** · Loopback quality and capacity measurements. **3** Linux test files at baseline. Examples or indirect checks. `TestBulkDirectionsVerifyReceiverBytesAndSampleResources`, `TestBulkRejectsCorruptDownloadAndInvalidUploadProof`. Next case. Calibration against independent short/long load scenarios. Validation. loopback + benchmark.
- **`tools/wssresume-pilot`** · Resume experiment command. **1** Linux test files at baseline. Examples or indirect checks. `TestPendingOpenDoesNotBlockResume`, `TestExitAdmitsReplacementWhenSessionCapacityIsFull`. Next case. Sustained disconnection while resume is pending. Validation. loopback + benchmark.
