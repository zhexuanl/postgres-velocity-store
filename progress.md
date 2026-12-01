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

## Next gate

Compare physical retrieval of bounded adaptive summaries against short fixed tiles with exact clipped boundaries using the reconciled key and feed mix. Establish an economical compaction unit, ordered commit coverage and replay identity before using the overlay as a durable path. Production request-level throughput, p99.9, storage cost and failover remain open.
