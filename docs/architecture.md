# Velocity Store architecture

## Active baseline

| Area | Status | Contract and verification |
| --- | --- | --- |
| Tenant, entity, combination, event identity | ACCEPTED | Entity is `(tenant,type,opaque id)`. Event ID is unique inside it. Typed composite keys must use a collision-free representation before reaching the store. Same timestamp keeps distinct identities. Verify with namespace collisions and replays. |
| Time, numeric, money and nulls | ACCEPTED | Signed UTC epoch micros over the Gate 2 bounded domain, exact half-open membership. Amount is nullable signed minor units, currency is part of state scope, sum is exact and AVG is rational. Verify against ScanOracle. The client adapter owns exact decimal conversion and canonical currency policy. |
| Projection, predicate, state identity and evolution | ACCEPTED | Authored definitions supply typed projections and predicates. Merge only states with compatible tenant, key, input, predicate, numeric semantics, version and coverage. V001's single amount field and ALL/FAILED predicates are storage controls. A definition change requires compatible state reuse or a rebuild from retained projections. |
| Physical unit, addressing, directory and SQL schema | ACCEPTED | First durable version uses immutable contribution rows, a per-entity head and sparse short fixed tile rows via V001. Indexed time bounds provide exact clips. There is no separate pack directory in V001. Verify on a disposable primary. |
| Density policy, historical range summaries, packs, encoding and TOAST | PROVISIONAL | Packed adaptive layouts and multi-level summaries remain candidates. Set byte caps, checksum, state/format versions and content identity only when a codec is selected. Compare actual transfer, access and maintenance before selection. |
| Admission, replay, commit coverage and publication | ACCEPTED | One synchronous primary transaction under the per-entity head lock. Identical content reuses its sequence and conflicting content fails. Replay receipts remain durable. Compact every touched tile through the selected prefix and publish atomically. Verify through lock contention, rollback, lost responses and pinned readers. |
| Shared query, exact edges, overlay and output | ACCEPTED | One pinned data snapshot and bounded SQL retrieval. Plan disjoint bands of all endpoints, share states with compatible features, and use existing linear, suffix and range-tree folds. Compare persisted and direct reads to ScanOracle. |
| Authoring and service boundary | ACCEPTED | Users define their own event projections, entities, aggregations, windows and joins with a Chronon-style SDK. Java validates and executes the definitions. gRPC uses Protocol Buffers. The reference catalogue supplies test cases and load shapes. |
| Feature and key compilation | PROVISIONAL | V001 accepts request-bound feature values and already resolved entity keys. Dynamic registration needs canonical expressions, exact typed projection and version contracts, including safe fallback to retained data when a state has no compatible history. |
| In-lock compaction, capacity and recovery | ACCEPTED | Explicit entity compaction bounded by admitted overlay capacity. PostgreSQL transaction recovery preserves atomicity. Fail closed at configured row budgets. Autovacuum reclaims obsolete heap versions when snapshots permit. Verify local restarts and publication races. |
| Partition lifecycle, retention and receipt expiry | BLOCKED | Destructive retirement depends on enforceable replay and retention contracts. Preserve raw projection and receipt authority. Test old snapshots and a stale compactor before enabling physical removal. |
| Multi-entity coordination, routing, scheduling and shard migration | DEFERRED | Group by primary and fence ownership before acknowledging authoritative writes. Cross-entity atomicity, failover guarantees and the availability contract remain open. |
| Nextval cutoffs, per-feature queries and rounded edges | REJECTED | Commit order, bounded work and exact intervals are correctness requirements. |

[Single-primary decision and assumptions](adr/0001-single-shard-prefix-and-fixed-tiles.md) · [User-authored definition contract](adr/0002-user-authored-definitions.md) · [Build plan and gates](build-plan.md)

## Gate 0 — Architecture reconciliation

PATA defines transaction, retention and placement candidates alongside window-independent state and shared request planning. SMTI refines that state layout and makes per-band coverage explicit. Keep their logical snapshot contract. Benchmark an indexed event baseline and sparse fixed-resolution summaries before choosing a physical layout. [PATA proposal](PostgreSQL%20Aggregate-Aware%20Velocity%20Storage%20Engine.md) · [SMTI extension](Architecture%20Research%20Extension%20Chronon-Inspired%20PostgreSQL%20Velocity%20Engine.md)

## Requirements and working assumptions

| Status | Contract |
| --- | --- |
| Required | Standard PostgreSQL as durable authority, Java execution, exact half-open event-time windows between one minute and 365 days, late and out-of-order events, read-your-writes and strict per-entity visibility, entity-affinity scaling and efficient retention. |
| Acceptance targets | 10,000 sustained business TPS, at least 100 outputs per transaction, retrieval p99.9 at most 40 ms. Measure a full transaction's feature retrieval including queueing, all entity reads and Java evaluation. Report errors, timeouts and rejections with this result. |
| Provisional workload | Mean fan-out 5, 50,000 contributions/s, up to 50,000 entity reads/s and 64 encoded payload bytes per contribution. Peak, skew, predicate width, independent endpoints, late-event age and event size need traces. |
| Product decisions open | Current-event inclusion, atomic evaluate-and-append, cross-entity transaction atomicity, persistence in the 40 ms budget, replay and retention horizons, corrections, failure model, RPO and RTO. No storage commitment depends on assuming answers. |

## Contradictions and ranked risks

| Rank | Finding | Required resolution or experiment |
| --- | --- | --- |
| 1 | PATA §3 hashes tenant, type and ID. PATA §§8–10 and SMTI §§15–19 omit type from key examples. Two entity types with the same textual ID can share a bucket, aliasing the head and payload. | Carry full entity identity through routing, keys and predicates. Verify same-ID isolation in every physical prototype. |
| 2 | PATA §§9, 16 and SMTI §26 depend on receipt uniqueness inside an origin cohort. Moving the same event ID to a different caller-supplied cohort bypasses that uniqueness. Sequence allocation can also precede an intervening commit and leave a coverage hole. | Derive the cohort from immutable identity or maintain separate identity authority. Define replay cutoff and outcomes for prior receipts, conflicts, repeated entries in a batch and unknown commits. Prove a finalized prefix through transactional locking or explicit gap accounting. |
| 3 | PATA §§18, 23 and SMTI §35 rely on MVCC. A lock acquired by the first SELECT of a repeatable-read transaction can wait after its snapshot is already pinned. Reads across independent snapshots can mix pre-publication delta with post-publication base. | Select authority, generation, base and delta with one valid data snapshot. Validate fence acquisition separately from snapshot timing. PostgreSQL repeatable read uses the first non-control statement's snapshot. [PostgreSQL isolation](https://www.postgresql.org/docs/18/transaction-iso.html) |
| 4 | PATA §§20–21 and SMTI §35 leave visibility semantics unsettled. A fresh post-ack snapshot can contain an event at the exclusive upper endpoint while the feature correctly excludes it. Advancing the endpoint admits its timestamp peers. Independent shard commits permit partial business-transaction visibility. | Define own-event semantics explicitly before ingestion. Per-entity primary reads, transaction-wide snapshots and atomic evaluate-and-append require different coordination. |
| 5 | SMTI §§22–24 require per-band coverage. A terminal leaf `[0,8)` containing events at 1 and 6 serves requests `[0,4)` and `[4,8)`. The union covers the whole leaf, yet its aggregate cannot serve either band. Missing finer tiles can mean an enclosing terminal, missing state, or empty data. | A summary must lie wholly in one elementary band. Decode each crossing leaf once and assign every boundary event to its band. Require directory evidence of emptiness or coverage. |
| 6 | PATA §§22, 26 and 28 can stall retirement when an expired, uncompacted contribution precedes a retained one. An old compactor can republish expired data after retirement. | Account for expired sequences when advancing the prefix. Publish against the active retention and ownership epochs and protect readers across physical reclamation. Test quiet entities and restart after each lifecycle transition. |
| 7 | SMTI §16 changes the delta version field. Projection encoding and aggregate-state meaning evolve independently. A predicate, unit or null-policy change can invalidate old tile IR while its bytes still decode. | Keep codec and state meaning distinct. Rebuild from retained projections or reject incomplete coverage for the new state. |
| 8 | PATA §§29–34 and SMTI §§38–43 count round trips, probes and bytes at different levels. A single SQL batch can still issue hundreds of index probes. A head lock serializes one gateway entity despite sharding. Late arrivals can rewrite old leaves and ancestors. | Measure each cost at the relevant layer. Pick storage, batching and placement from mixed-workload results. |

## Minimal candidate

1. **Truth and control.** One authoritative PostgreSQL primary per entity under a fenced owner. Use an entity-first event index for the experimental baseline and an atomic transaction for contribution and receipt. Compare full indexed scans for correctness and calibration. The supported online path must bound historical reads.
2. **First summary candidate.** Sparse, fixed-aligned summaries independent of window length. Read complete interior regions and exact edges, sharing work across output features. Use current committed contributions beyond the covered prefix as a bounded overlay. Test one simpler fixed layout before adding an adaptive hierarchy. Heavy boundary occupancy can invalidate a single fixed resolution.
3. **Publication invariant.** Within snapshot `s`, retained contributions through covered prefix `C` belong to the published base, and committed contributions after `C` through visible prefix `L` belong to the delta. `C ≤ L`. Regions partition the relevant event-time coverage within each representation. One publication transaction installs a new base and advances `C`, making the two representations observationally equivalent before and after the change. The prefix proposal requires proof that eligible commits cannot land behind it.
4. **Physical comparison.** Test adaptive individual rows and packed siblings only if the fixed layout fails on boundary reads or lookup cost. Analyze retention with the proposed layout because a partition organization that permits cheap retirement can make queries fan out across hundreds of partitions. Caches, temporal rings and extra stores require a demonstrated bottleneck and an invalidation or recovery contract.

An unsplittable timestamp atom can summarize all rows at one tick because any half-open interval either includes or excludes that tick. Distinct timestamps in one terminal block still require exact boundary reconstruction. An ingestion watermark cannot establish commit coverage, and append-oriented storage still incurs freezing, visibility-map upkeep and mutable metadata maintenance.

## Gate 1 — Executable slice

`Velocity.evaluate(snapshot, features)` receives the already committed logical set. Entity identity is `(tenant,type,id)`. Contribution identity is `(entity,eventId)`. Repeated identities cause rejection, including identical copies, even outside requested scopes. Durable replay admission and correction semantics remain open.

Event time uses signed UTC epoch microseconds. Reserve `Long.MAX_VALUE` as an exclusive endpoint so every admitted event has a representable upper bound. Windows `[a,b)` accept equal endpoints and reject reversal. Length and retention admission belong to the eventual online API. Equal timestamps preserve all distinct contribution identities.

Each feature selects one exact case-sensitive currency tag and one registered predicate, `ALL` or `FAILED`. Amount is a nullable signed 64-bit integer in that tag's minor units. Conversion and currency canonicalization require a product policy. All outputs retain request order, including repeated definitions.

| Operation | Intermediate state | No matching values |
| --- | --- | --- |
| COUNT(*) | Row count including null amounts | 0 |
| COUNT(amount) | Count of non-null amounts | 0 |
| SUM | Exact integer sum and non-null count | null |
| AVG | Same sum and count, finalized as a reduced rational | null |
| MIN / MAX | Min/max of non-null amounts, guarded by non-null count | null |

The state combines by addition and extrema with an empty identity. Addition and extrema are associative and commutative, subject to the represented population. Counts are bounded by the input list's cardinality and the sum uses `BigInteger`. COUNT, SUM and AVG state support subtraction given valid subset counts and sums. MIN and MAX require retaining candidates for removal. FIRST/LAST require a total tie order, and exact distinct and percentiles need state that can grow with the population or value domain. Those operations and variance need their own contracts.

**Correctness argument.** Sorted distinct endpoints produce adjacent half-open bands. Membership of any requested window is constant within each band. The floor endpoint assigns every eligible event to exactly one active band per scope. Each requested window spans whole bands and folds only those bands, so associativity yields the same state as folding its qualifying events directly. Finalization occurs after the fold, preventing an average-of-averages error.

**Cost of this implementation.** Per scope, `W` distinct windows and `Q` distinct endpoints cost `O(W log(Q+1))` to construct after the request scan. Each matching event has one `O(log(Q+1))` band lookup per requested predicate. Each distinct window merges its covered bands once and shares that state across applicable outputs. In the worst case, these folds perform `O(WQ)` band merges. Add a linear identity check over the full snapshot and account for integer arithmetic width. SMTI §24's linear termination cost needs additional structure for arbitrary overlapping windows. Compare rescan, band folds and a range tree in Gate 2 before optimizing.

## Gate 2 — Temporal representation decision

Use the original 50,000-key control alongside the reference scenario of 149,475 accepted keys/s, 82,041 group envelopes/s, 237,954 series updates/s and 111,250 logical key reads/s at the same 10,000 decision requests/s. The reference fixture is partial and uses explicit approximate distinct definitions. Keep exact distinct, approximate distinct and numeric aggregation as separate contracts. Do not admit the fixture's money casts to the exact path until decimal semantics are settled. [Workload reconciliation](research/gate2-workload.md)

Keep a sparse fixed layout for the storage control and the unchanged scan oracle as the correctness reference. Use bounded adaptive terminals as a gateway candidate. Dense fixed daily terminals lose on boundary work, yet the adaptive tree's extra nodes make row-per-node retrieval a physical hypothesis. Retain suffix and range-tree folds as alternatives to linear evaluation. Stress cases show fewer merges and allocations, while the fixture-width case calls for a measured selection threshold. [Java experiment and bounds](research/temporal-gate2.md)

Keep the exact committed overlay as the candidate foreground path and treat a rebuilt root as a candidate maintenance unit. Current in-memory append copies the identity set and rewrites touched roots, making it unsuitable as a synchronous ingestion algorithm. The PostgreSQL experiment confirmed one-statement visibility for a known committed prefix. Ordered prefix assignment, fencing and durable replay still need proof. [PostgreSQL visibility experiment](research/postgres-gate2.md)

Keep indexed events as the sparse retrieval control. In the Gate 2 warm four-hour dense fixture, fixed packs cut DataRow bytes with TOAST access and roughly 2.28× the statement WAL on replacement. The follow-up compared typed minute range reads and smaller adaptive packs. Ranges reduced sparse buffer hits from 98 to 28 versus `ANY` with equal transfer. Adaptive packs reduced dense hits from 128 to 17 versus ranges, while a narrow sparse request decoded 32 states to use one. Existing-minute pack replacement produced 20,405 WAL bytes versus 19,553 for a tile after checkpoint. Use range rows in V001 and keep packs as a dense candidate. Pack insertion, splits, concurrent load and deployment-version behavior need evidence before choosing format, caps or crossover thresholds. [Gate 2 SQL results](research/postgres-gate2.md) · [Layout settlement probe](research/physical-settlement.md)
