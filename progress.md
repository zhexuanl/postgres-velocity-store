# Engineering progress

## Gate 0 — Reconciled

- Compared PATA and SMTI, kept the full entity key and the one-snapshot base/overlay invariant, and prioritized fixed summaries with an indexed-event control. [Architecture and risk register](docs/architecture.md)
- Checked the consequential temporal and PostgreSQL mechanisms against primary material and local source. Chronon is fingerprinted per inspected file because the local archive has no Git metadata. [Reference evidence](docs/research/source-evidence.md)
- Reproduced 100.9152 TB of annual logical payload at the stated provisional write rate and payload width. Retention, head contention and physical layout remain open to experiments. [Capacity model and measurement plan](docs/research/capacity.md)

## Gate 1 — Executable slice

- Implemented exact shared-window evaluation and an independent per-feature scan oracle. Golden cases cover signed boundaries, timestamp ties, nullable amounts, exact wide sums and rational averages, isolation, duplicate identity rejection and a 144-feature request. JetCheck compares 500 generated requests and snapshots against the oracle per suite run.
- Java 21 target, single Maven module, JUnit and JetCheck test scope. No OpenSpec artifacts. Verified with Maven 3.9.9 and JDK 25 targeting release 21.

## Verification

| Check | Observed result |
| --- | --- |
| `mvn -B clean verify` | 6 tests passed, 0 failures, 0 errors, 0 skipped. The JetCheck test runs 500 generated cases. Maven produced the jar. |
| Independent review with `jshell --class-path target/classes` | An ad hoc check compared 61,440 outputs across all 1,024 subsets of ten windows over four ticks. Both predicates and all six operators agreed with a direct filter and exact fraction comparison. This check used a fixed snapshot with timestamp ties, negative amounts and nulls. |
| `python scripts/capacity.py` | Default figures matched the arithmetic above. Sampled conditional inputs produced 102.40 MB/s read traffic, 25.60 MB/s WAL and a lower bound of 15 balanced shards. Those inputs are fixtures, so the outputs are arithmetic checks. |
| `python scripts/capacity.py --tps invalid` | Rejected input with exit code 2. |

## Gate 2 — Workload and exact temporal covers

- Reproduced 149,475 accepted key records/s and 111,250 key reads/s at 10,000 synchronous decisions/s. Measured catalogue structure separately from provisional rates. The three JSON joins cover 7,400 modeled decisions/s, and 13 catalogue series explicitly require approximate distinct. The exact evaluator keeps its numeric contract. [Inventory and sizing](docs/research/gate2-workload.md)
- Extracted reusable aggregate state and added fixed and adaptive temporal covers over an immutable base with exact delta projections. The scan oracle and Gate 1 entry point remain in service. Compared linear, suffix and range-tree folds. In the 11-window gateway fixture, adaptive terminal processing fell from 6,000 to 85 atoms while candidates rose from 2 to 56. [Java results and reproduction](docs/research/temporal-gate2.md)
- `mvn -B verify` passed 15 tests. Gate 2 runs 250 generated cases across both layouts and all three folds, comparing fresh build, late append and base-plus-delta against the independent oracle. The Java experiment also checked identical results while measuring allocation and traversal.
- PostgreSQL 14.24 returned the same exact state from event rows, tile rows and byte-bounded packs. Dense binary DataRow bytes were 1,017,060, 27,110 and 19,872 respectively. In the concurrent schedule, the fresh reader saw sum 82 before and after publication and the pinned reader stayed at 53. [SQL metrics, schedule and reproduction](docs/research/postgres-gate2.md)

## Milestone 1 — Baseline reproduction and settlement

- Started from clean HEAD `33290682feb31308862c3f9ac953f2c32ef8936d`. Ran `mvn -B clean verify`: 15 tests passed, including the Gate 1 and Gate 2 JetCheck properties. `java -cp 'target/classes;target/test-classes' io.velocity.TemporalExperiment` reproduced the counts, including 6,000 versus 85 gateway atoms and 2 versus 56 candidates in the 11-window fixture. JVM median timings varied from the earlier run. `python scripts/workload_inventory.py` reproduced 31 entities, 78 group-bys, 3 joins, 123 series, 208 outputs and 118 historical states.
- Separate read, commit-coverage and lifecycle reviews grounded one-statement reads, locked contiguous sequencing and atomic row publication. The read review enumerated 7,224 signed tile and edge partitions. A lifecycle model checked cutoff and retention algebra across 12,150 scenarios, including negative controls. Physical SQL and durable tests remain distinct from these proofs. [Decision record](docs/adr/0001-single-shard-prefix-and-fixed-tiles.md) · [Build plan](docs/build-plan.md)
- Reproduced the Gate 2 query and visibility probe in a fresh disposable PostgreSQL 14.24 database. Dense binary DataRow bytes matched 1,017,060 / 27,110 / 19,872 for events, tiles and packs. Sparse bytes matched 879 / 1,611 / 1,196. Late-append, tile and pack statement WAL matched 49,574 / 19,553 / 44,636 bytes. The mixed-snapshot control again returned 48 versus the coherent 82. Rancher's Docker engine was unavailable, so the experiment used an isolated WSL cluster. [Reproduction command and fixture](docs/research/postgres-gate2.md)
- The focused layout probe matched raw results for six windows in two fresh databases. Range reads reduced wide-sparse tile buffer hits from 98 to 28 versus `ANY`. Adaptive packs cut wide-dense hits from 128 to 17 versus ranges, but decoded 32 states to use one on the narrow sparse control. Existing-minute update WAL was 20,405 for a pack and 19,553 bytes for a tile. Selected sparse minute range rows for V001 and retained packs as a provisional dense candidate. [Measurement and command](docs/research/physical-settlement.md)

## Milestone 2 — Durable slice verified

- Added V001 bootstrap and the Java `PostgresVelocityStore` entry point. Acknowledge atomic per-entity appends, reuse exact receipts on retries, reject conflicts before capacity, read disjoint persisted states and clipped projections in one statement, and publish a prefix through explicit compaction. Fixed V001 predicates exercise the storage mechanics. User-authored definitions and their native Proto/gRPC entry point follow the separate definition contract.
- With `VELOCITY_JDBC_URL` set to the disposable cluster, `mvn -B clean verify` passed 20 tests with no skips, including five real PostgreSQL cases. The tests compare with ScanOracle through publication and client reopen, exercise a rejected batch, early replay classification and a real head lock wait, and read during a blocked compactor. A separate live probe passed 7,500 oracle comparisons and five invalid-text cases. Independent review enumerated 36,100 signed window/predicate cases and checked 4,115,400 eligibility and coverage decisions. [Run the integration suite](README.md#real-postgresql-verification)
- A fast PostgreSQL restart preserved 433 contribution rows, 183 tile rows, sum of latest sequences 433 and sum of covered sequences 425. This was a controlled restart. Crash during publication and failover require separate tests.
- TigerStyle follow-up added finite statement and write-lock deadlines plus checks on write counts before commit. A held-head timeout left the next sequence available for retry. A test-local zero-row cutoff update failed after the real tile upsert and rolled that upsert back before a successful retry. The integrated `mvn -B clean verify` rerun on JDK 21.0.5 against PostgreSQL 14.24 passed **22 tests, 7 live database tests, 0 failures and 0 skips** with `-Xlint:all -Werror`. Independent review found no remaining defect in those paths. The read cancellation timer lacks a dedicated held-relation test.

## Next ready work

Register a versioned user-authored count or sum through the native Protocol Buffers contract and compile it in Java against the durable path. Independently measure bounded compaction lock tenure and dense long-window access. Receipt retirement and destructive retention depend on replay and retention policy. Production request-level throughput, p99.9, storage cost and failover remain open. [Authoring decision](docs/adr/0002-user-authored-definitions.md)
