# Gate 2 workload reconciliation

PATA and SMTI sized an initial scenario at 10,000 requests/s, five entity contributions per request and up to five entity reads per request. Keep that as a control scenario. Use the reference workload as the higher-fan-out comparison, with 10,000 synchronous decisions/s concurrent with 16,180 feed-only events/s. Both scenarios are assumed. Neither is measured production traffic, and neither establishes the request-level p99.9 target of 40 ms. [PATA](../PostgreSQL%20Aggregate-Aware%20Velocity%20Storage%20Engine.md) · [SMTI](../Architecture%20Research%20Extension%20Chronon-Inspired%20PostgreSQL%20Velocity%20Engine.md) · [Reference workload §§2, 6](../reference-workload.md)

## Rates and their units

| Unit | PATA/SMTI scenario | Reference scenario |
| --- | ---: | ---: |
| Synchronous decision requests/s | 10,000 | 10,000 |
| Additional feed input events/s | Unspecified | 16,180 |
| All input events/s | Unspecified | 26,180 |
| Accepted key records/s | 50,000 assumed entity contributions | 149,475, of which 70,408 decision and 79,067 feed |
| Accepted carrier-group records/s | Unspecified | 82,041, of which 43,808 decision and 38,233 feed |
| Accepted series contributions/s | Unspecified | 237,954, of which 125,701 decision and 112,253 feed |
| Logical key reads/s | Up to 50,000 | 111,250 |
| Logical carrier-group reads/s | Unspecified | 44,500 |
| Aggregate feature outputs/s | At least 1,000,000 at the original 100-per-request target | 503,600 for the three specified joins, plus 61,600 derivations |

- An **input event** can be a request or a feed. Attempts and their outcomes are distinct events in this scenario. A **key record** means at least one matching series for an event and logical entity key. A **series contribution** is one admitted update to a window-independent aggregate definition. A **carrier-group record** batches accepted keys for an event under a proposed carrier. It can still contain several independently addressed key contributions and is distinct from a catalogue `group_bys` definition.
- Independently summing the detailed workload rows reproduces **164,460 → 149,475** key, **88,810 → 82,041** carrier-group and **327,940 → 237,954** series rates before and after the assumed filters. Key rates are 5.71 per input event and 2.99× the old entity-contribution fixture. Reads are 11.125 logical keys per decision and 2.225× the old read fixture. Key reads count logical demand. Statements, probes, pages and payload transfers depend on the layout and batching.
- The three joins give 139/49/44 aggregate outputs plus 14/8/6 derivations at 1,800/1,400/4,200 requests/s. Their weighted totals cover 7,400 decisions/s. The other five decision types total 2,600 decisions/s and have no join definitions in the JSON. Preserve the 100-output capacity scenario. The available counts do not establish full-mix output rate or the mix of computation shapes in the missing joins.

## Catalogue audit and sharing

Run `python scripts/workload_inventory.py` from the repository root. It checks the fixture structurally using one source per group as represented in the supplied JSON. It keeps entity/version, projected key bindings, event cohort, literal predicate and operand settings in the sharing signatures. Window name and current-event inclusion are output concerns for this historical-state comparison. Real compatibility also requires equal tenant, authority, semantics and coverage. [Definitions fixture](../definitions-reference.json)

| Join | Group-by parts | Keys / modeled carriers | Raw series definitions | Aggregate outputs | Distinct key/window pairs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ecom authorisation | 51 | 20 / 7 | 82 | 139 | 70 |
| Payment order | 27 | 13 / 5 | 34 | 49 | 30 |
| Digital log-in | 19 | 8 / 3 | 27 | 44 | 20 |

The fixture has 31 entities, 78 group-bys and 3 joins. Raw series counts differ from the prose approximation of 80/33/24. Named aggregate-output counts agree. Count window shapes by kind, length and unit per key. Maximum distinct window shapes on one key are 11/8/6 for the three joins. Runtime anchors, calendar boundaries and coincident endpoints determine actual band counts. Catalogue-wide 193 of 208 named outputs use `LAST`, 10 use `THIS` and 5 use `PREVIOUS`. A common-endpoint path targets the shared upper endpoint of `LAST` windows at one request instant. The fixture still warrants a general overlapping-interval path and a synthetic many-endpoint case.

| Sharing opportunity | Fixture evidence | Physical constraint |
| --- | --- | --- |
| Event projections | Expanding group-bys by source event type gives 89 candidate bindings, including 83 unique full projections and 77 unique event/key bindings. | Union required fields and evaluate once per event/key where one owner can address the projection. Distinct event identities or key placements still need independently valid references. |
| Predicates | 78 conditional occurrences across source event types collapse to 28 distinct event-type/expression pairs. | Memoize only before fanning out and when typed expression, source filters and input semantics agree. Different key/predicate states still require separate membership. |
| Aggregate state | 208 named windows use 123 raw series. Literal historical signatures give 118 operation states and 89 predicate scopes across 68 source/key cohorts. Sharing repeated states and compatible sufficient components leaves 130 candidate components from 143 unshared component instances. | Historical states share across window lengths when their covered sets match. Reuse sum and non-null count for SUM and AVG. Row count is separate. Variance moments are a candidate with unresolved finalization and each exact set or sketch occupies one inventory slot of variable width. |
| Temporal coverage | 139/49/44 outputs across 70/30/20 key/window pairs. | Retrieve common coverage once per key and snapshot, combine states only across disjoint covered events, and decode crossing terminal projections once before distributing events to exact bands. |

For example, `card_out_e` requests approved billing SUM, AVG and row COUNT. A shared approved-amount state can use one exact sum and one non-null amount count. The approved-row count still includes a row with a null amount. The fixture's monetary expressions use `double(...)` even where the workload describes exact scale-2 decimals. The inventory tracks literal expressions. Exact decimal parsing, scale, currency, null policy and predicate evaluation require an agreed adapter before treating this fixture as executable under the exact contract. `include_current` needs request-time admission rules for event identity and interval membership before its delta can reuse historical state safely.

### Persistence sensitivity

For comparison only, 365 days at sustained rates and a common 64-byte payload per hypothetical envelope gives 100.92 TB for the old entity assumption. The corresponding reference figures are 480.26 TB per-series, 301.69 TB per-key, 165.58 TB per-carrier and 52.84 TB per-input. An event/key envelope eliminates up to 88,479 repeated envelope instances/s versus a per-series envelope, a **37.2% count reduction**. Carrier grouping can consolidate 67,434 key envelopes/s further, while preserving key membership, index and receipt obligations. One projection per input event could cut repeated raw payload copies when key records can reference it cheaply. Independent primary ownership can require per-owner copies or remote reads. These are multiplicity sensitivities. Payload widths, references, indexes, receipts, shard locality, WAL and retention vary by layout, so the TB figures cannot be used as absolute savings or mixed into one storage estimate.

## Distinct is a separate contract

The 123 raw series contain 11 exact unique-count definitions (20 named outputs) and 13 approximate unique-count definitions (25 named outputs). Exact distinct over multiple intervals needs retained canonical values or an exact bounded-domain representation. The union of those states counts a repeated value once, including repeats across intervals. Summing finalized distinct counts over disjoint event regions would double-count shared values. Budget exact-state bytes and merge cost by value cardinality and skew before putting it on the retrieval SLA.

The approximate operation needs an explicit error, confidence and versioned merge contract. DataSketches Theta retains hashes in its unsampled mode. Hash collisions are still possible for distinct original values. If the policy requires mathematically exact results below a threshold, retain collision-resolved typed values until conversion and keep approximation explicit after conversion. Benchmark those definitions independently against exact cardinality over the same windows. Gate 2's exact numeric evaluator does not serve either distinct operation or variance. [Apache DataSketches Theta states](https://datasketches.apache.org/docs/Theta/ThetaSetOpsCornerCases.html)
