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

## Next gate

Prototype a sparse fixed-resolution exact cover and compare it against indexed events. Resolve terminal-leaf splitting, empty-versus-missing coverage and bounded boundary reconstruction with adversarial oracle comparisons. Run a deterministic real-PostgreSQL visibility schedule before committing to an overlay publication design. Production throughput, latency, storage cost and durability under failover still require measurements.
