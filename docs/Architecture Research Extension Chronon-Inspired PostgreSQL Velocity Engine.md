# **Architecture Research Extension: Chronon-Inspired PostgreSQL Velocity Engine**

## **Executive decision**

After inspecting Chronon's aggregation source code, I would **retain the fundamental correctness model of our previous PATA architecture, but significantly simplify its aggregate representation and historical read path.**

Chronon's most valuable contribution is not its streaming infrastructure, its particular bucket sizes or its sawtooth window algorithm.

It is the separation of three concerns:

1. **What is aggregated:** window-independent intermediate representations.
2. **Where it is aggregated:** sparse temporal regions at different resolutions.
3. **When it is aggregated:** historical materialization combined with recent contributions.

For our engine, a fourth concern is mandatory:

**Exactly which committed contributions are represented by each aggregate state.**

That fourth dimension is what makes immediate consistency, late-arriving events and atomic compaction possible.

I propose evolving the existing design into a **sparse mergeable temporal storage engine**, backed entirely by standard PostgreSQL.

The intended architecture is:

**Java Velocity Execution Engine**

100+ feature definitions → shared aggregate states → shared temporal plan

### **PostgreSQL authoritative storage**

Entity commit and coverage metadata

**Historical representation**

Collapsed range summaries

Sparse multi-resolution tiles

Exact boundary blocks

**Committed overlay**

New event contributions

Late event contributions

Bounded pending coverage

**Atomic compaction publication**

Native PostgreSQL transactions, WAL, MVCC and recovery

Optional execution accelerators

Immutable cache · adaptive rings · DABA Lite · FiBA

The optional accelerators are not required for correctness. This is important: we should be able to restart every Java instance without losing feature state or serving stale results.

# **Part I — Source-code-driven research**

## **1. What Chronon actually implements**

I retrieved the relevant Scala source files from the `airbnb/chronon` repository rather than relying only on its documentation.

| Source implementation                                        | Verified mechanism                                           | Architectural decision    |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------- |
| [TileCodec.scala](https://github.com/airbnb/chronon/blob/main/online/src/main/scala/ai/chronon/online/TileCodec.scala?utm_source=chatgpt.com) | Window-independent aggregate serialization                   | Adopt and extend          |
| [HopsAggregator.scala](https://github.com/airbnb/chronon/blob/main/aggregator/src/main/scala/ai/chronon/aggregator/windowing/HopsAggregator.scala?utm_source=chatgpt.com) | Sparse maps per resolution and sorted output arrays          | Adopt                     |
| [Resolution.scala](https://github.com/airbnb/chronon/blob/main/aggregator/src/main/scala/ai/chronon/aggregator/windowing/Resolution.scala?utm_source=chatgpt.com) | Day, hour and five-minute hops with window-dependent tail resolution | Adapt, not reproduce      |
| [SawtoothOnlineAggregator.scala](https://github.com/airbnb/chronon/blob/main/aggregator/src/main/scala/ai/chronon/aggregator/windowing/SawtoothOnlineAggregator.scala?utm_source=chatgpt.com) | Collapsed history plus tail hops and streaming contributions | Adopt conceptually        |
| [SawtoothMutationAggregator.scala](https://github.com/airbnb/chronon/blob/main/aggregator/src/main/scala/ai/chronon/aggregator/windowing/SawtoothMutationAggregator.scala?utm_source=chatgpt.com) | Window-specific collapse and rounded temporal boundaries     | Reject rounded boundaries |
| [TwoStackLiteAggregationBuffer.scala](https://github.com/airbnb/chronon/blob/main/aggregator/src/main/scala/ai/chronon/aggregator/windowing/TwoStackLiteAggregationBuffer.scala?utm_source=chatgpt.com) | FIFO aggregate queue with amortized constant-time operations | Optional accelerator      |

### **Source-level findings**

**TileCodec**

`buildRowAggregator()` constructs a row aggregator using unwindowed aggregation definitions. `makeTileIr()` normalizes and serializes the intermediate state, together with an `isComplete` flag.

`expandWindowedTileIr()` subsequently expands the stored states into window-specific outputs.

This verifies that Chronon removes the window dimension from its persisted tile IR.

However, it does **not establish that Chronon automatically deduplicates every mathematically equivalent aggregate**, such as sharing the sum and count used by AVG with independently defined SUM and COUNT features.

That is an opportunity for our feature compiler to go further.

**HopsAggregator**

`HopsAggregatorBase.init()` allocates an array of timestamp-keyed hash maps, one per resolution.

`HopsAggregator.update()` updates the relevant maps for an incoming row. `toTimeSortedArray()` converts those sparse maps into ordered arrays.

This is particularly suitable for constructing immutable PostgreSQL aggregate packs in Java.

However, a single event can still update multiple relevant resolutions. We must distinguish efficient sparse construction from low physical write amplification.

**Sawtooth aggregation**

The source defines `BatchIr` and `FinalBatchIr` containing collapsed state and tail hops.

`SawtoothOnlineAggregator.lambdaAggregateIr()` initializes from collapsed historical state, processes streaming contributions, and merges relevant tail hops.

But `SawtoothMutationAggregator.updateIr()` explicitly rounds the lower window boundary using `TsUtils.round()`. Its collapsed state is also constructed around configured windows and a batch reference time.

Therefore, its representation is not a general-purpose exact arbitrary-interval index.

We should adopt its historical collapse principle, not its exact serving algorithm.

**Two-Stacks Lite**

The implementation's `pop()` method can traverse the deque in reverse when its front segment is exhausted.

That confirms amortized efficiency, but also confirms the potential for an individual expensive operation. For a strict p99.9 target, this distinction matters.

### **Licensing and evidence limitation**

The retrieved Chronon files and repository license use Apache 2.0. This is generally compatible with commercial distribution, subject to its attribution, notice, modification and other license obligations.

The source inspection used the `main` branch and returned individual Git blob hashes. I have not established a single pinned repository commit or audited the complete Flink emission path. Consequently, the cumulative streaming-snapshot concern remains a protocol risk to handle explicitly, rather than a newly verified claim about every Chronon streaming configuration.

# **Part II — First-principles synthesis**

## **2. The fundamental storage model**

The engine must distinguish three different coordinates.

| Coordinate             | Meaning                                                      |
| ---------------------- | ------------------------------------------------------------ |
| Event time             | Determines membership in a feature window                    |
| Commit sequence        | Determines whether an event has become logically visible     |
| Publication generation | Determines which compacted representation is currently authoritative |

These are independent.

For example:

| Event | Event time         | Commit sequence |
| ----- | ------------------ | --------------- |
| A     | December 1, 10:00  | 1001            |
| B     | December 1, 10:01  | 1002            |
| C     | November 29, 15:30 | 1003            |

Event C belongs to historical event time but recent commit order.

An architecture that uses only event-time watermarks cannot correctly distinguish whether C has already been incorporated into a historical aggregate.

This is why our storage model needs both **temporal coverage and committed-contribution coverage**.

For entity \(e\), database snapshot \(s\), and requested interval \([a,b)\):

\[ F(e,a,b,s)= \operatorname{finalize} \left( \bigoplus_{\substack{x\in E_e(s)\\a\le t(x)<b}} \operatorname{lift}(x) \right) \]

Where:

- \(E_e(s)\) is the committed logical event set.
- \(t(x)\) is the event timestamp.
- `lift` converts an event into its intermediate aggregate state.
- \(\oplus\) is the aggregate merge operation.
- `finalize` converts intermediate state into the feature value.

This equation is the authoritative specification. Every optimization must return the same result.

## **3. Window-independent intermediate representations**

This is the strongest Chronon mechanism to adopt immediately.

Consider:

```
COUNT(amount, 5m)
COUNT(amount, 1h)
COUNT(amount, 24h)
COUNT(amount, 365d)

SUM(amount, 5m)
SUM(amount, 1h)
SUM(amount, 24h)
SUM(amount, 365d)

AVG(amount, 5m)
AVG(amount, 1h)
AVG(amount, 24h)
AVG(amount, 365d)
```

There are 12 feature definitions but only two independent sufficient statistics, assuming consistent null handling:

```
count
sum
```

AVG is an output expression, not an independently stored historical state.

Twelve feature outputs share the same two historical aggregate fields. The window dimension belongs to query execution, not tile storage.

### **State identity**

A reusable intermediate state should be identified by:

```
record StateKey(
    int inputExpressionId,
    int predicateId,
    int aggregationFamilyId,
    int numericSemanticsId,
    int nullPolicyId,
    int stateVersion
) {}
```

Notice the absence of `windowDuration`.

Two features can share a state only when their input, filtering, numeric and null semantics are compatible.

For example:

```
SUM(amount WHERE channel = ATM)
SUM(amount WHERE channel = POS)
```

These cannot share a single sum state.

They may, however, share event decoding and predicate evaluation.

## **4. Aggregate capability model**

Do not treat every aggregate as interchangeable.

| Aggregate            | Intermediate representation                 | Mergeable | Invertible               | Bounded state             |
| -------------------- | ------------------------------------------- | --------- | ------------------------ | ------------------------- |
| COUNT                | Count                                       | Yes       | Yes                      | Yes                       |
| SUM                  | Exact accumulator                           | Yes       | Yes                      | Yes, given numeric bounds |
| AVG                  | Sum + count                                 | Yes       | Yes                      | Yes                       |
| MIN                  | Minimum                                     | Yes       | No                       | Yes                       |
| MAX                  | Maximum                                     | Yes       | No                       | Yes                       |
| Variance             | Count + sum + sum of squares, or equivalent | Yes       | Conditionally            | Yes, given numeric bounds |
| FIRST / LAST         | Timestamp, tie-breaker, value               | Yes       | No                       | Yes                       |
| Exact distinct count | Exact set or specialized index              | Yes       | Not as a simple set      | No, generally             |
| Exact percentile     | Distribution or order-statistic index       | Possible  | Representation-dependent | No, generally             |

An exact distinct-count aggregate is mergeable by set union. The problem is its potentially unbounded state size, not a lack of associativity.

Similarly, MIN/MAX support efficient range aggregation even though subtraction is impossible.

### **Initial fast-path contract**

The 40 ms SLA should initially cover registered, bounded-state, mergeable aggregate families.

Exact distinct counts and percentiles should remain separate capability classes with independently validated resource and latency limits.

Otherwise, a single expensive feature definition can invalidate the entire 100-feature latency contract.

## **5. Information-theoretic limitations**

Suppose a five-minute tile stores:

```
COUNT = 2
SUM   = 100
MIN   = 20
MAX   = 80
```

Consider two possible histories.

**History A**

Before 10:02:30: SUM = 20

**History B**

Before 10:02:30: SUM = 80

Both histories have identical tile summaries. Their exact partial-window results differ.

Therefore, **a coarse aggregate tile cannot, in general, answer an arbitrary partial-tile query exactly**.

No choice of database or compression algorithm changes this fact.

For a fixed set of supported additive features, we may retain a lossless timestamp-indexed contribution representation instead of complete original transaction records. We may also combine all contributions sharing an indistinguishable timestamp where that preserves the required semantics.

But arbitrary future feature definitions require additional underlying attributes.

### **Design consequences**

- Keep exact temporal information throughout the required online retention horizon.
- Compress event projections rather than retaining unnecessary transaction columns.
- Use hierarchical summaries to skip exact event data during ordinary reads.
- Never discard boundary information simply because a tile becomes old.
- Separate the retention policy for original financial transactions from the sufficient information required by the velocity engine.

# **Part III — Choosing the architecture**

## **6. Architecture decision matrix**

| Architecture                           | Read efficiency                 | Write efficiency               | Exact arbitrary ranges    | Operational complexity      |
| -------------------------------------- | ------------------------------- | ------------------------------ | ------------------------- | --------------------------- |
| Indexed PostgreSQL events              | Poor for dense long windows     | Good                           | Yes                       | Low                         |
| Flat immutable tiles                   | Moderate                        | Good                           | Requires exact boundaries | Low–moderate                |
| Sparse multi-resolution hops           | High                            | Good when batched              | Requires exact boundaries | Moderate                    |
| Dense time ring                        | High for configured windows     | High in memory                 | Conditional               | Moderate                    |
| Dyadic aggregation                     | High, bounded decomposition     | Ancestor maintenance cost      | Yes with exact leaves     | Moderate                    |
| Persistent segment tree                | High algorithmically            | Path-copy amplification        | Yes                       | High                        |
| Augmented B-tree                       | High algorithmically            | Ancestor updates               | Yes                       | High in standard PostgreSQL |
| Prefix index                           | Excellent for invertible states | Late-event maintenance cost    | Conditional               | Moderate                    |
| Aggregate-aware LSM runs               | Good if run count is bounded    | Potentially high               | Yes with exact boundaries | High                        |
| Collapsed history + exact boundaries   | Excellent for reusable regions  | Depends on invalidation        | Conditional               | Moderate                    |
| Sparse adaptive tiles + bounded deltas | Strong theoretical fit          | Requires compaction validation | Yes for supported states  | Moderate–high               |

These assessments are architectural expectations, not measured performance rankings.

### **Selected direction**

I would keep the previous adaptive tile mechanism, incorporate Chronon's window-independent IR and sparse hop construction, and introduce exact historical collapse through larger reusable range summaries.

I would **not** introduce a separate persistent segment tree, a complete LSM engine, a dense time ring and a checkpoint subsystem simultaneously.

That would solve overlapping problems with four different mechanisms.

## **7. Sliding-window algorithms and their place in the design**

Chronon's Two-Stacks Lite implementation should not automatically become our persistent aggregation algorithm.

The IBM research makes an important distinction between FIFO and out-of-order sliding-window aggregation.

| Algorithm                 | Ordering model      | Update complexity*              | Suitability                          |
| ------------------------- | ------------------- | ------------------------------- | ------------------------------------ |
| Two-Stacks / SWAG         | FIFO                | Amortized O(1), worst-case O(n) | Simple in-memory windows             |
| Two-Stacks Lite           | FIFO                | Amortized O(1)                  | Reduced intermediate-state overhead  |
| DABA                      | FIFO                | Worst-case O(1)                 | Latency-sensitive ordered windows    |
| DABA Lite                 | FIFO                | Worst-case O(1)                 | Preferred FIFO accelerator candidate |
| FiBA                      | Out-of-order        | Amortized O(log(d+1))           | Hot, out-of-order entity state       |
| Sparse temporal hierarchy | Arbitrary intervals | Hierarchy-dependent             | Persistent historical range index    |

\*Complexity refers to individual window operations and aggregate operations under the corresponding algorithm's assumptions. It does not include durable database I/O, network latency, bulk expiry or maintaining multiple independent windows.

IBM's DABA research establishes worst-case constant-time FIFO window operations without requiring invertible aggregates. DABA Lite reduces the intermediate aggregate storage requirement from approximately \(2n\) to \(n+2\). FiBA uses a finger B-tree to exploit locality of out-of-order updates. 

research.ibm.com+2



### **Where I would use them**

**Persistent PostgreSQL historical index**

Exact arbitrary intervals · all supported entities

**DABA Lite**

Ordered, monotonically advancing configured windows

Potential accelerator for repeated FIFO queries.

**FiBA**

Dense, out-of-order hot-entity windows

Potential accelerator when temporal locality is strong.

Both accelerators are optional and reconstructible from PostgreSQL.

A FIFO queue cannot directly answer every arbitrary historical interval. Maintaining one queue per feature window also reintroduces the state duplication that Chronon's IR eliminates.

Therefore, neither algorithm replaces the general historical range index.

For our initial implementation, I would use neither on the persistent path. Revisit them only when profiling demonstrates that particular hot entities benefit from specialized in-memory execution.

# **Part IV — Recommended temporal data structure**

## **8. Sparse Mergeable Temporal Index**

I will refer to the evolved architecture as **SMTI — Sparse Mergeable Temporal Index**.

This is a working architectural name, not an existing open-source product.

It combines:

- Chronon's sparse multi-resolution hops.
- Window-independent aggregate vectors.
- Our previous adaptive terminal leaves.
- Direct-address range decomposition.
- Transactional committed-delta coverage.
- PostgreSQL-managed physical retention.

### **Temporal hierarchy**

Candidate mixed-radix hierarchy. The five-minute and hourly levels borrow from Chronon; the calendar hierarchy and adaptive sub-minute index are extensions for exact long-window serving.

The hierarchy is a logical address space. We do not allocate every node for every entity.

The proposed initial resolutions are:

| Resolution                 | Purpose                           |
| -------------------------- | --------------------------------- |
| Multi-day dyadic ranges    | Collapse large historical regions |
| Day                        | Physical retention alignment      |
| Hour                       | Common medium-window coverage     |
| Five minutes               | Efficient short-window coverage   |
| Minute                     | Fine-grained temporal coverage    |
| Adaptive sub-minute splits | Bound dense boundary processing   |

Chronon's five-minute, hourly and daily hops make reasonable benchmark candidates. They are not inherently optimal for our workload.

We should compare this mixed-radix hierarchy against a fully binary hierarchy. Larger branching factors reduce depth but can increase the number of summaries needed to cover an interval.

## **9. Adaptive sparse representation**

A populated temporal node has one of four representations.

| Representation   | Purpose                                                     |
| ---------------- | ----------------------------------------------------------- |
| `INTERNAL`       | Aggregate summary and materialized descendants              |
| `INLINE_LEAF`    | Small exact event or daily-summary collection stored inline |
| `BLOCK_LEAF`     | Reference to an immutable packed event block                |
| `TIMESTAMP_ATOM` | Summary for all events sharing one timestamp                |

An absent node may represent an empty region or a region covered by a terminal ancestor. The query algorithm must distinguish these cases.

### **Example: sparse account versus dense merchant**

**Sparse account**

Day tile

3 events

Exact inline projections

No hourly or minute descendants required.

**Dense merchant**

Materialize finer resolutions only where density justifies them.

The inline-leaf representation is a refinement of the earlier PATA design. It eliminates a separate block lookup and block-row overhead for small entities.

This matters because sparse entities may vastly outnumber hot entities.

### **Leaf limits**

Provisional prototype settings:

```
Maximum leaf event count:       256
Maximum leaf encoded bytes:     8 KiB
Maximum inline payload:          1 KiB
Calendar leaf populated days:    8–16
```

The limits must include a maximum encoded event size. Otherwise, one exceptionally large projection can violate the byte budget.

A large payload must either have a supported separately stored representation or be rejected from this fast-path schema.

## **10. Sparse construction followed by ordered encoding**

Chronon's construction method is directly useful.

```
final class SparseTileBuilder {

    private final Map<TileKey, AggregateVector> states;

    void add(EventProjection event) {
        for (TileKey key : relevantTiles(event.time())) {
            states.computeIfAbsent(
                key,
                ignored -> AggregateVector.identity()
            ).accumulate(event);
        }
    }

    TilePack finish() {
        return TilePack.fromSorted(
            states.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .toList()
        );
    }
}
```

This pseudocode illustrates the construction mechanism, not the final optimized implementation.

For production, avoid object-heavy hash maps for dense entities. Compare primitive-key hash maps, sorted-array merging and direct dense-slot arrays inside the compaction builder.

Most importantly, do not execute PostgreSQL updates inside `add()`.

A batch of 1,000 events may update the same hourly or daily state many times in memory. Only the final changed state should be published to PostgreSQL.

# **Part V — Exact collapsed historical representations**

## **11. How we should adapt Chronon's collapsed IR**

Chronon's `FinalBatchIr` is tied to configured windows and a batch reference time.

For arbitrary exact intervals, I propose a different interpretation:

> A collapsed IR is an aggregate vector representing one explicitly identified, contiguous event-time interval and an explicitly defined committed contribution set.

```
record RangeState(
    long fromInclusive,
    long toExclusive,
    long coveredSequence,
    int stateVersion,
    AggregateVector vector
) {}
```

In our default implementation, the entity's current `covered_seq` establishes the common coverage boundary of the published historical index.

The individual tile does not need to repeat it physically in every row.

### **Long-window retrieval**

Conceptual illustration, not a literal 365-day cover. Actual aligned ranges are computed from query endpoints.

The existing calendar hierarchy already provides a general form of collapsed historical IR.

Therefore, I would **not create a separate checkpoint table initially**.

Larger calendar tiles are our reusable historical checkpoints.

## **12. Prefix, suffix and checkpoint reuse**

For additive aggregate states, a prefix index can provide:

\[ A([a,b))=P(b)-P(a) \]

But this does not work for MIN/MAX.

For example:

```
MAX([0,100)) = 500
MAX([0,20))  = 500
```

We cannot derive the maximum over `[20,100)` from those two values.

Consequently, the default persistent representation should use mergeable, disjoint temporal summaries rather than depend exclusively on prefix subtraction.

### **Optional configured-window checkpoints**

Suppose a frequently requested feature has a 90-day window.

A checkpoint for an interior region fully contained in the requested interval might reduce dozens of tile reads to one checkpoint read.

However, reuse is valid only if:

1. The checkpoint interval lies completely inside the requested window.
2. Its state schema matches.
3. Its historical coverage is compatible with the query snapshot.
4. It does not overlap other selected states.
5. All intervening committed contributions are accounted for exactly once.

A late arrival into that interval can invalidate the checkpoint.

The simplest safe validation compares the checkpoint's publication generation against the entity's current generation. Unfortunately, frequent hot-entity compaction can make such checkpoints almost useless.

**Decision:** treat dedicated checkpoints as a later measured optimization. Use the existing canonical calendar summaries for v1.

## **13. Cumulative snapshots versus independent deltas**

This is a critical correctness distinction.

| Record                | Meaning               |
| --------------------- | --------------------- |
| Cumulative snapshot A | Contributions 1–100   |
| Cumulative snapshot B | Contributions 1–150   |
| Independent delta C   | Contributions 101–150 |

Valid:

```
Snapshot A + Delta C
```

Valid:

```
Snapshot B
```

Invalid:

```
Snapshot A + Snapshot B
```

The last expression counts contributions 1–100 twice.

An `isComplete` flag is insufficient to establish non-overlapping logical coverage.

Our system will use:

```
Historical base:   sequence ≤ covered_seq
Committed overlay: covered_seq < sequence ≤ last_seq
```

Both bounds are read under the same PostgreSQL snapshot.

That is more precise than relying on a batch-upload timestamp or tile-completion flag.

# **Part VI — Physical PostgreSQL storage**

## **14. Minimal durable table layout**

The previous PATA design already contained much of the necessary transactional machinery. We should evolve those schemas instead of inventing another independent persistence model.

| Table           | Physical responsibility                        | Lifecycle                    |
| --------------- | ---------------------------------------------- | ---------------------------- |
| `entity_head`   | Commit sequence, coverage, generation          | Mutable metadata             |
| `event_delta`   | Newly committed event projections              | Append, drop sealed epoch    |
| `event_receipt` | Stable logical deduplication identity          | Append, drop identity cohort |
| `calendar_tile` | Collapsed multi-day range summaries            | Transactional current state  |
| `day_tile`      | Sparse intraday summaries and leaf descriptors | Transactional current state  |
| `event_block`   | Exact historical event projections             | Immutable blocks             |
| `bucket_owner`  | Routing and migration fencing                  | Mutable control metadata     |
| `shard_state`   | Retention and ingestion-epoch state            | Mutable control metadata     |

Maintenance queues and coverage tables from the earlier design remain necessary for safe reclamation.

There is no separate Redis, RocksDB, persistent ring store or external aggregation database.

## **15. Schema: entity commit metadata**

```
CREATE TABLE velocity.entity_head (
    bucket_id      integer NOT NULL,
    tenant_id      bigint NOT NULL,
    entity_id      bigint NOT NULL,

    state_version  integer NOT NULL,

    last_seq       bigint NOT NULL DEFAULT 0,
    covered_seq    bigint NOT NULL DEFAULT 0,
    generation     bigint NOT NULL DEFAULT 0,

    pending_bytes  bigint NOT NULL DEFAULT 0,

    PRIMARY KEY (
        bucket_id,
        tenant_id,
        entity_id
    ),

    CHECK (covered_seq <= last_seq),
    CHECK (pending_bytes >= 0)
);
```

The pending event count can be derived as:

```
last_seq - covered_seq
```

This assumes one contiguous sequence per accepted contribution and no unaccounted sequence gaps.

We should also prototype batched sequence advancement per entity. Updating this row for every individual gateway transaction risks excessive lock contention and MVCC churn.

## **16. Schema: committed contributions**

```
CREATE TABLE velocity.event_delta (
    ingest_epoch   bigint NOT NULL,

    bucket_id      integer NOT NULL,
    tenant_id      bigint NOT NULL,
    entity_id      bigint NOT NULL,

    seq            bigint NOT NULL,
    event_id       uuid NOT NULL,
    event_time     timestamptz NOT NULL,

    format_version smallint NOT NULL,
    projection     bytea NOT NULL,

    PRIMARY KEY (
        ingest_epoch,
        bucket_id,
        tenant_id,
        entity_id,
        seq
    )
)
PARTITION BY RANGE (ingest_epoch);
```

New writes do not need to update all historical resolutions synchronously.

The committed delta remains the exact authoritative representation until compaction incorporates it.

### **Why ingestion-time partitioning?**

A transaction arriving today with an event timestamp from six months ago should enter the current ingestion epoch.

This keeps the foreground append lifecycle separate from historical event-time retention.

After compaction, the event is stored in its proper historical event-time cohort.

## **17. Schema: sparse historical tiles**

Rather than introducing separate tables for each Chronon hop size, use a single logical intraday tile table.

```
CREATE TABLE velocity.day_tile (
    cohort_day     date NOT NULL,

    bucket_id      integer NOT NULL,
    tenant_id      bigint NOT NULL,
    entity_id      bigint NOT NULL,

    state_version  integer NOT NULL,

    level          smallint NOT NULL,
    tile_start     bigint NOT NULL,

    kind           smallint NOT NULL,
    event_count    bigint NOT NULL,

    ir             bytea NOT NULL,

    inline_payload bytea,
    block_id       bigint,

    PRIMARY KEY (
        cohort_day,
        bucket_id,
        tenant_id,
        entity_id,
        state_version,
        level,
        tile_start
    ),

    CHECK (event_count > 0),
    CHECK (
        (kind = 0 AND inline_payload IS NULL
                  AND block_id IS NULL)
        OR
        (kind = 1 AND inline_payload IS NOT NULL
                  AND block_id IS NULL)
        OR
        (kind = 2 AND inline_payload IS NULL
                  AND block_id IS NOT NULL)
        OR
        (kind = 3 AND inline_payload IS NULL
                  AND block_id IS NULL)
    )
)
PARTITION BY RANGE (cohort_day);
```

Kinds:

```
0 = INTERNAL
1 = INLINE_LEAF
2 = BLOCK_LEAF
3 = TIMESTAMP_ATOM
```

The timestamp atom's temporal identity derives from its single-timestamp tile key. Its separately stored raw chunks can be located using the entity, cohort and atom timestamp.

The logical tile addressing scheme must be versioned and validated. In a mixed-radix hierarchy, `level` alone does not establish width unless the resolution schedule is part of the storage-format contract.

### **Example rows**

| Entity     | Level      | Tile start | Kind        | Count   |
| ---------- | ---------- | ---------- | ----------- | ------- |
| Account A  | Day        | 00:00      | Inline leaf | 3       |
| Merchant B | Day        | 00:00      | Internal    | 900,000 |
| Merchant B | Hour       | 09:00      | Internal    | 41,000  |
| Merchant B | 5m         | 09:05      | Internal    | 3,200   |
| Merchant B | 1m         | 09:07      | Internal    | 630     |
| Merchant B | Sub-minute | 09:07:00   | Block leaf  | 156     |

The sparse account has no materialized hourly descendants.

The merchant receives progressively finer indexing because its density requires it.

## **18. Schema: collapsed calendar tiles**

```
CREATE TABLE velocity.calendar_tile (
    bucket_id      integer NOT NULL,
    tenant_id      bigint NOT NULL,
    entity_id      bigint NOT NULL,

    state_version  integer NOT NULL,

    slab_start     date NOT NULL,
    level          smallint NOT NULL,
    slot           integer NOT NULL,

    kind           smallint NOT NULL,
    populated_days integer NOT NULL,

    ir             bytea NOT NULL,
    day_entries    bytea,

    PRIMARY KEY (
        bucket_id,
        tenant_id,
        entity_id,
        state_version,
        slab_start,
        level,
        slot
    ),

    CHECK (level BETWEEN 0 AND 9),
    CHECK (populated_days > 0)
);
```

A calendar leaf can hold a bounded ordered array of daily summaries:

```
[
    (2026-11-27, IR1),
    (2026-11-29, IR2),
    (2026-12-01, IR3)
]
```

No row is required for an empty day.

One calendar tile can represent a large historical region without accessing the corresponding event partitions.

The calendar index can later be physically partitioned by coarse slab boundaries if its growth justifies that. Initially, keeping it entity-addressable avoids unnecessary time-partition fan-out for long-window summaries.

## **19. Schema: immutable exact event blocks**

```
CREATE TABLE velocity.event_block (
    cohort_day     date NOT NULL,

    bucket_id      integer NOT NULL,
    tenant_id      bigint NOT NULL,
    entity_id      bigint NOT NULL,

    block_id       bigint NOT NULL,
    atom_tick      bigint,

    event_count    integer NOT NULL,
    min_tick       bigint NOT NULL,
    max_tick       bigint NOT NULL,

    format_version smallint NOT NULL,
    checksum       bigint NOT NULL,
    payload        bytea NOT NULL,

    PRIMARY KEY (
        cohort_day,
        bucket_id,
        tenant_id,
        entity_id,
        block_id
    ),

    CHECK (event_count > 0),
    CHECK (min_tick <= max_tick)
)
PARTITION BY RANGE (cohort_day);
```

The previous event-receipt, ownership-fencing, epoch-coverage and retired-block schemas remain unchanged in principle.

### **Binary block representation**

The tile owns the aggregate vector. The event block owns the exact event projection. Avoid unnecessary duplication of the same vector in both tables.

For small terminal nodes, `inline_payload` eliminates the block-table access.

For large blocks, test row-packed versus column-packed encoding.

## **20. Alternative physical optimization: sibling packs**

One SQL row per logical tile is easy to implement, but may create excessive B-tree probes.

Chronon's conversion from sparse maps into ordered arrays suggests a useful alternative.

Instead of persisting:

```
Hour 09:00 → IR1
Hour 10:00 → IR2
Hour 11:00 → IR3
...
```

Store a compact sparse pack:

```
Day 2026-12-01:

[
    (09:00, IR1),
    (10:00, IR2),
    (11:00, IR3)
]
```

More generally, one pack can hold the populated child descriptors of a parent temporal node.

**Individual tile rows**

09:00 | IR

10:00 | IR

11:00 | IR

12:00 | IR

Precise retrieval, more index entries.

**Sparse sibling pack**

Parent tile key

09:00 | IR

10:00 | IR

11:00 | IR

12:00 | IR

Fewer probes, potentially more retrieved bytes.

This gives us an important physical-layout choice.

| Individual rows             | Packed siblings                     |
| --------------------------- | ----------------------------------- |
| Smaller update granularity  | Fewer heap tuples and index entries |
| Exact per-key retrieval     | Improved contiguous decoding        |
| Higher index-probe count    | Potentially larger TOAST reads      |
| Less unrelated summary data | Pack-level rewrite amplification    |

I would prototype both behind the same storage interface.

Do not maintain both physical representations in production unless measured benefits justify the duplication.

The pack size should be byte-bounded. An unbounded entity-level blob would be particularly dangerous because updating or retrieving it could require substantial TOAST work.

# **Part VII — Read execution: the most important algorithm**

## **21. Compile the entire request before contacting PostgreSQL**

The read engine should operate on a transaction-level execution plan, not individual feature requests.

```
record FeaturePlan(
    List<EntityPlan> entities,
    List<OutputExpression> outputs
) {}

record EntityPlan(
    EntityKey entity,
    List<AggregateStateSpec> states,
    List<TimeInterval> disjointRanges,
    List<TileKey> canonicalTiles,
    List<TileKey> boundaryAncestors
) {}
```

The compiler performs five transformations:

1. **Group by entity**

   Resolve entity identities and authoritative shard ownership.

2. **Deduplicate aggregate states**

   Share sufficient statistics across compatible feature definitions.

3. **Decompose overlapping windows**

   Convert requested intervals into disjoint temporal ranges.

4. **Calculate physical retrieval keys**

   Determine canonical aggregate tiles and possible boundary ancestors.

5. **Group requests by PostgreSQL shard**

   Execute one batched retrieval plan per required shard.

## **22. Shared temporal decomposition**

Let the requested windows be:

```
W1 = [t - 5m, t)
W2 = [t - 1h, t)
W3 = [t - 24h, t)
W4 = [t - 30d, t)
W5 = [t - 365d, t)
```

Instead of independently decomposing all five windows, create five disjoint bands.

Illustrative intervals, not drawn to scale.

Once the states of these five bands have been calculated:

```
W1 = S5
W2 = merge(S4, S5)
W3 = merge(S3, W2)
W4 = merge(S2, W3)
W5 = merge(S1, W4)
```

Only four additional vector merges are required to construct the five window states from their five disjoint band states.

This works for non-invertible associative aggregates such as MIN/MAX as well as additive aggregates.

For arbitrary overlapping windows with different end timestamps, sort all endpoints, evaluate their elementary intervals, and build a small temporary aggregate tree in Java.

## **23. Selecting the exact aggregate cover**

The selection problem is:

> Find a collection of non-overlapping stored summaries and exact boundary fragments whose union equals the requested interval's historical event set.

For a laminar temporal hierarchy, choose the largest fully contained materialized tiles.

If a tile only partially intersects the interval:

- An internal node is decomposed into smaller regions.
- An inline leaf is filtered directly.
- A block leaf is retrieved and filtered exactly.
- A timestamp atom is either fully included or excluded.

### **Direct-address planning**

```
ReadPlan planIntervals(
    List<TimeInterval> disjointRanges,
    TemporalHierarchy hierarchy
) {
    Set<TileKey> canonical = new HashSet<>();
    Set<TileKey> ancestors = new HashSet<>();

    for (TimeInterval range : disjointRanges) {

        canonical.addAll(
            hierarchy.maximalAlignedCover(range)
        );

        ancestors.addAll(
            hierarchy.ancestorPath(range.start())
        );

        ancestors.addAll(
            hierarchy.ancestorPath(
                range.endExclusive() - 1
            )
        );
    }

    return new ReadPlan(canonical, ancestors);
}
```

The `-1` operation assumes timestamps have been converted to integral ticks at the engine's supported precision.

The ancestor lookup is necessary because a requested fine-grained tile may not exist when its events are represented by a larger adaptive terminal leaf.

**Missing tile does not necessarily mean empty interval.**

### **Resolving the retrieved cover**

```
ResolvedCover resolve(
    ReadPlan plan,
    TileDirectory directory
) {
    ResolvedCover cover = new ResolvedCover();

    for (TileKey key : plan.canonicalKeys()) {

        Tile tile = directory.find(key);

        if (tile != null) {
            cover.addSummary(tile);
        }
    }

    for (TileKey key : plan.boundaryAncestors()) {

        Tile tile = directory.find(key);

        if (tile != null
                && tile.isTerminal()
                && plan.partiallyIntersects(tile)) {

            cover.addBoundaryLeaf(tile);
        }
    }

    return cover.deduplicate();
}
```

The production resolver must associate each summary and boundary fragment with its elementary query interval, rather than simply merging every retrieved tile together.

The persisted hierarchy must enforce that a terminal node cannot simultaneously have active descendants.

### **Why this matters**

A pointer-based tree requires discovering child addresses as the query progresses.

Our direct-address hierarchy calculates candidate addresses before database execution. PostgreSQL can resolve those candidates and locate their required immutable boundary blocks inside one retrieval statement.

This removes recursive network exchanges.

It does not eliminate database index probes.

## **24. One ordered traversal across multiple windows**

This is where Chronon's sorted sparse arrays become particularly useful.

After PostgreSQL retrieval, represent historical summaries as:

```
record OrderedFragment(
    long start,
    long end,
    AggregateVector state
) {}
```

Sort selected non-overlapping fragments by event-time start.

Then merge them into the disjoint feature bands using an ordered sweep.

```
AggregateVector[] evaluate(
    QueryPlan plan,
    HistoricalFragments history,
    List<EventProjection> committedDelta
) {
    AggregateVector[] bands =
        allocateBandStates(plan);

    for (OrderedFragment fragment : history.summaries()) {

        int band = plan.findContainingBand(
            fragment.start(),
            fragment.end()
        );

        bands[band].merge(fragment.state());
    }

    for (EventBlock block : history.boundaryBlocks()) {

        for (EventProjection event : block.events()) {

            int band = plan.findBand(event.time());

            if (band >= 0) {
                bands[band].accumulate(event);
            }
        }
    }

    for (EventProjection event : committedDelta) {

        int band = plan.findBand(event.time());

        if (band >= 0) {
            bands[band].accumulate(event);
        }
    }

    return bands;
}
```

For sorted events and sorted endpoints, band assignment can use a two-pointer sweep instead of binary searching for every event.

A boundary block shared by several requested intervals is decoded once. Its individual events are assigned to their respective disjoint bands.

This is superior to scanning the same block separately for every feature window.

### **Evaluation complexity**

Let:

| Symbol | Definition                                   |
| ------ | -------------------------------------------- |
| \(F\)  | Number of output features                    |
| \(S\)  | Number of independent aggregate state fields |
| \(Q\)  | Number of elementary disjoint intervals      |
| \(K\)  | Number of selected historical summaries      |
| \(B\)  | Total exact boundary events decoded          |
| \(D\)  | Uncompacted committed contributions          |
| \(P\)  | Number of candidate physical lookup keys     |

With bounded-state aggregates and a shared ordered execution plan, the approximate application-side cost is:

\[ O(KS+(B+D)S+QS+F) \]

Additional costs may arise from predicate evaluation, sorting and numeric arithmetic.

The database cost depends on \(P\), index depth, page locality, TOAST access, partition pruning and cache residency.

**The number of selected summaries is not the same as the number of requested index probes.**

We need to measure both.

## **25. Worked example: 100 features in one transaction**

Assume a fraud transaction requires features for five entities:

- Customer.
- Account.
- Device.
- Merchant.
- IP address.

For each entity, evaluate five windows and four aggregate outputs:

```
Windows:
5m, 1h, 24h, 30d, 365d

Outputs:
COUNT, SUM, AVG, MAX
```

Total:

\[ 5\times5\times4=100 \]

Assuming non-null amounts and compatible feature semantics, the intermediate state requires only:

```
COUNT
SUM
MAX
```

AVG derives from SUM and COUNT.

### **Detailed example for one entity**

Suppose the historical summaries are:

| Disjoint temporal band | Count | Sum  | Max  |
| ---------------------- | ----- | ---- | ---- |
| 365d–30d ago           | 3     | 300  | 120  |
| 30d–24h ago            | 2     | 90   | 60   |
| 24h–1h ago             | 1     | 80   | 80   |
| 1h–5m ago              | 2     | 120  | 100  |
| Last 5m                | 2     | 80   | 50   |

A late event with amount 40 commits within the last-five-minute interval but has not been compacted.

### **100-feature execution example**

Entity

Customer

Include committed late event

| Window   | Count | Sum  | Avg   | Max  |
| -------- | ----- | ---- | ----- | ---- |
| **5m**   | 3     | 120  | 40    | 50   |
| **1h**   | 5     | 240  | 48    | 100  |
| **24h**  | 6     | 320  | 53.33 | 100  |
| **30d**  | 8     | 410  | 51.25 | 100  |
| **365d** | 11    | 710  | 64.55 | 120  |

Total output features

# **100**

Disjoint ranges across entities

# **25**

State types per entity

# **3**

Final suffix-vector merges

# **20**

Synthetic example. The five entities have equivalent event timings with different amount multipliers to illustrate all 100 outputs. The 20 merges exclude the work of calculating the initial disjoint-range states.

The execution plan produces 100 feature outputs from 25 disjoint range states, rather than issuing 100 independent SQL aggregation queries.

If all entities are on different PostgreSQL shards, up to five shard retrieval operations execute concurrently.

If entities are co-located, their plans can share a single shard request.

# **Part VIII — Write, compaction and publication**

## **26. Foreground write path**

The foreground writer should not maintain every hierarchical tile.

Its responsibility is to establish an immediately visible, durable contribution.

1. Resolve entity contributions and immutable event identities.
2. Route contributions to their authoritative PostgreSQL shards.
3. Validate ownership, retention and active ingestion epoch.
4. Lock the relevant entity head and check idempotency.
5. Append the accepted contributions and receipt records.
6. Advance the transactional committed sequence.
7. Commit PostgreSQL and acknowledge success.
8. Signal asynchronous compaction eligibility.

No foreground write needs to wait for a historical hourly or daily summary to be rebuilt.

The newly committed contribution participates in subsequent feature reads through the committed overlay.

### **Batching**

```
WriteResult appendBatch(EntityBatch batch) {

    return transactions.execute(tx -> {

        tx.validateFences(batch);

        EntityHead head =
            tx.lockEntity(batch.entityKey());

        List<Contribution> accepted =
            tx.removeVerifiedDuplicates(batch);

        tx.enforceAdmissionLimits(head, accepted);

        SequenceRange assigned =
            assignContiguousRange(
                head.lastSeq(),
                accepted.size()
            );

        tx.batchInsertReceipts(accepted, assigned);

        tx.batchInsertDeltas(accepted, assigned);

        tx.advanceHead(
            assigned.last(),
            encodedBytes(accepted)
        );

        return new WriteResult(assigned);
    });
}
```

The transaction executor must not return an acknowledged success before the PostgreSQL commit completes.

## **27. Historical compaction: sparse map to immutable representation**

The compactor operates over a bounded committed sequence prefix.

```
CompactionPlan build(EntitySnapshot snapshot) {

    List<EventProjection> events =
        snapshot.uncoveredPrefix();

    Map<LocalDate, List<EventProjection>> byDay =
        groupByEventDay(events);

    List<TileChange> tileChanges =
        new ArrayList<>();

    List<EventBlock> newBlocks =
        new ArrayList<>();

    for (var entry : byDay.entrySet()) {

        DayIndex oldIndex =
            snapshot.loadAffectedNodes(entry.getKey());

        DayIndex updated =
            adaptiveBuilder.merge(
                oldIndex,
                entry.getValue()
            );

        tileChanges.addAll(updated.changedTiles());
        newBlocks.addAll(updated.newBlocks());
    }

    CalendarChanges calendar =
        calendarBuilder.rebuildAffectedRanges(
            tileChanges
        );

    return new CompactionPlan(
        snapshot.generation(),
        snapshot.coveredSeq(),
        snapshot.capturedEndSeq(),
        tileChanges,
        newBlocks,
        calendar
    );
}
```

### **Publication**

All affected blocks, intraday summaries, calendar summaries and the new coverage boundary must become visible in one PostgreSQL transaction.

The publication transaction validates:

```
Expected entity generation
Expected previous coverage
Current ownership epoch
Current retention epoch
Current aggregate-state version
```

A stale compactor must fail its publication and retry.

The final committed state is equivalent to replacing:

```
Base[1..1000] + Delta[1001..1100]
```

with:

```
Base[1..1080] + Delta[1081..1100]
```

The sequence intervals are disjoint.

## **28. Why we should not build an unrestricted LSM hierarchy**

A conventional LSM-inspired design could append many immutable tile-delta runs and merge them during reads.

This avoids immediate historical block rewrites.

But if an entity accumulates an unbounded number of overlapping runs:

\[ \text{Read cost}\propto \text{Number of overlapping runs} \]

That violates the tail-latency objective.

I would start with one published historical representation and one bounded committed overlay.

If late-event rewriting becomes too expensive, introduce a small number of additional immutable overlay runs per affected region.

Such an extension requires explicit limits on:

- Runs per region.
- Unmerged contribution count.
- Unmerged bytes.
- Run coverage metadata.
- Compaction debt.

Do not add multiple LSM levels simply because RocksDB uses them. PostgreSQL is already managing its own physical storage structures underneath our application.

# **Part IX — Adaptive temporal rings**

## **29. Should the ring exist?**

Yes, potentially—but only as an execution-layer optimization.

A dense persistent ring is a poor universal representation for a workload containing millions of sparse entities and a small number of extremely dense gateway entities.

### **Memory amplification**

For minute-resolution slots over 365 days:

\[ 365\times24\times60=525,600 \]

If each slot contains a 64-byte aggregate vector:

\[ 525,600\times64 =33,638,400\text{ bytes} \]

That is approximately 32.1 MiB per entity before slot timestamps, validity metadata and allocation overhead.

For 10,000 entities, this alone would require approximately 336 GB of decimal memory.

This is unacceptable as a default representation.

## **30. Adaptive ring design**

### **Sparse-to-dense execution state**

A ring slot must contain an absolute temporal identity.

```
record RingSlot(
    long absoluteTileStart,
    long publicationGeneration,
    AggregateVector state
) {}
```

A physical array index is calculated as:

```
int index = Math.floorMod(
    absoluteSlotNumber,
    ringCapacity
);
```

A slot is valid only if its absolute timestamp and state version match the requested slot.

Otherwise, wraparound could expose a stale aggregate from an earlier temporal cycle.

### **Promotion and demotion**

Benchmark promotion when:

- Entity activity is sufficiently dense.
- The same recent intervals are repeatedly queried.
- Sparse lookup overhead becomes material.
- A bounded memory allocation is available.

Use different promotion and demotion thresholds to prevent oscillation.

Late events within the cached range can be incorporated only when their committed coverage is verified. Late events outside the cached range remain accessible through PostgreSQL.

### **Cache consistency**

The cache must not become an alternative source of truth.

One safe strategy is to cache immutable historical materializations under:

```
(entity identity, ownership epoch,
 state version, publication generation)
```

A fresh PostgreSQL snapshot identifies the applicable generation and uncovered committed contributions.

If the generation matches, reuse the cached historical materialization and merge the delta from that snapshot.

If it does not match, retrieve the correct historical representation.

This may substantially benefit hot entities, but the generation-validation round trip remains necessary.

The system must also demonstrate acceptable behavior under cold-cache conditions.

# **Part X — PostgreSQL physical efficiency**

## **31. Index design**

The primary online access pattern is:

```
Known entity
+ known temporal tile key
+ known physical cohort
```

B-tree indexes are the natural initial choice for that access pattern.

| Storage structure | Primary index strategy                         |
| ----------------- | ---------------------------------------------- |
| Entity head       | B-tree entity identity                         |
| Committed delta   | B-tree entity identity + sequence within epoch |
| Calendar tiles    | B-tree entity + temporal address               |
| Intraday tiles    | B-tree entity + temporal address within cohort |
| Event blocks      | B-tree entity + block identity                 |
| Receipt           | Unique B-tree immutable event identity         |

BRIN indexes are more suitable for large physically correlated ranges, such as administrative scans over append-time data. They are not a substitute for precise entity-and-tile point lookups.

Partition pruning depends on the partition-key predicates available to the planner, not merely the presence of an index. 

postgresql.org



### **PostgreSQL partition access**

For an ordinary long-window query:

```
1 authoritative shard
1 entity-head lookup
Calendar tile lookups
Intraday tile lookups for partial-day ranges
Exact boundary block lookups
Bounded active delta epochs
```

The read does not scan every daily historical partition.

But with multiple arbitrary window endpoints, it may legitimately access several partial-day cohorts.

There is no universal two-partition bound for a 100-feature request.

## **32. TOAST and physical block size**

Benchmark the following application payload sizes:

| Block size | Potential advantage            | Main risk                             |
| ---------- | ------------------------------ | ------------------------------------- |
| 1–2 KiB    | Low random-fetch amplification | More tuples                           |
| 4 KiB      | Balanced block granularity     | Variable compression behavior         |
| 8 KiB      | Lower per-event metadata       | May require out-of-line storage       |
| 16 KiB     | Better packing                 | Additional TOAST access and rewriting |
| 64 KiB     | Better sequential compression  | Expensive exact boundary fetches      |

Do not assume that a packed application block maps to one PostgreSQL disk page.

In particular, a large sibling pack may reduce index probes while increasing bytes retrieved and rewritten.

The correct objective is measured physical bytes and latency—not a minimum row count.

## **33. MVCC and vacuum strategy**

The proposed architecture separates the large payload population from small mutable indexes.

**Append-oriented payloads**

Committed deltas

Exact event blocks

Idempotency receipts

Prefer bulk partition reclamation.

**Mutable metadata**

Entity commit heads

Tile directories

Ownership and lifecycle

Control update frequency and vacuum cost.

PostgreSQL still needs vacuum-related maintenance for insert-only tables, including transaction-ID freezing and visibility maintenance. 

postgresql.org



The goal is reduced MVCC churn, not zero vacuum.

Strict application-level immutability is not inherently better if it requires version-resolution queries, duplicate indexes and expensive garbage collection.

# **Part XI — Mathematical correctness and failure handling**

## **34. Correctness invariants**

| Invariant                               | Enforcement                                         |
| --------------------------------------- | --------------------------------------------------- |
| One logical accepted event contribution | Immutable identity and transactional receipt        |
| Contiguous committed sequence           | Entity-head lock and transactional allocation       |
| No historical/delta overlap             | Single `covered_seq` boundary                       |
| Exact temporal membership               | Half-open intervals and exact leaves                |
| No aggregate-cover overlap              | Canonical decomposition and terminal-node invariant |
| Atomic publication                      | PostgreSQL transaction                              |
| Consistent query snapshot               | Fresh authoritative-primary MVCC snapshot           |
| No stale owner acceptance               | Ownership epoch and fencing                         |
| Safe retention                          | Logical cutoff before physical reclamation          |
| Compatible aggregate state              | Explicit state-version validation                   |

### **Correctness argument**

Let the historical index represent contributions through sequence \(C\), and the committed head represent sequence \(L\).

Then:

\[ E=H_C\uplus D_{(C,L]} \]

For a commutative associative aggregate \(A\):

\[ A(E\cap W) = A(H_C\cap W) \oplus A(D_{(C,L]}\cap W) \]

The historical term is calculated from a non-overlapping temporal cover.

The delta term is calculated from exact event projections.

A compaction transaction moves a contiguous sequence prefix from the second term into the first without changing the logical event set.

Therefore, the aggregate remains unchanged by physical compaction.

This argument assumes that all persisted summaries correctly represent their descendants, that duplicate events are excluded, and that the operation is an insertion or otherwise follows a correctly specified correction protocol.

It is not a proof that the entire distributed implementation is correct.

## **35. Immediate committed-write visibility**

The write linearization point is the authoritative PostgreSQL commit.

The read snapshot point is the snapshot acquired by the feature-data retrieval operation.

A read initiated after an acknowledged write must acquire its snapshot after that commit and route to the authoritative primary.

PostgreSQL Repeatable Read provides a stable snapshot across statements in one transaction. An already established snapshot will not see a later commit, so we cannot reuse arbitrary old snapshots for new feature requests. 

postgresql.org



### **Cross-shard boundary**

A transaction-level request involving five shards can receive five individually consistent snapshots.

It does not automatically receive one global snapshot across independent PostgreSQL servers.

If all five entity contributions must become visible atomically as one business transaction, distributed transaction coordination is required unless they can be co-located.

The previous per-entity consistency model remains the default architectural assumption.

## **36. Late arrivals versus corrections**

These are different operations.

### **Late arrival**

A previously unseen event commits with an older event timestamp.

It participates immediately through the committed overlay and is merged into the appropriate historical tile during compaction.

### **Correction**

An already committed event is changed or retracted.

For invertible statistics, signed contributions may be sufficient:

```
Remove previous SUM contribution
Add corrected SUM contribution
```

For MIN/MAX, subtracting the old value is insufficient.

A general exact correction protocol must:

1. Locate the original contribution and its current logical version.
2. Determine whether it belongs to the historical base or the committed overlay.
3. Remove or replace it in the appropriate representation.
4. Recompute all affected non-invertible summaries.
5. Publish the updated event representation, identity version and coverage atomically.

The earlier insertion-only committed-overlay equation must be extended to account for contribution versions or retractions.

I would implement a separately serialized correction-and-repair path before attempting generalized asynchronous correction deltas.

Until that path is verified, arbitrary historical retractions are an unsupported operation—not an eventually consistent operation.

## **37. Recovery and retention**

| Failure                             | Required behavior                                     |
| ----------------------------------- | ----------------------------------------------------- |
| Crash before write commit           | No accepted contribution becomes visible              |
| Crash after commit, before response | Retry resolves through receipt                        |
| Compactor crash before publication  | Previous historical base remains authoritative        |
| Compaction transaction abort        | No partial representation becomes visible             |
| Replay                              | Duplicate contribution is rejected                    |
| Primary failure                     | Fenced promotion with acknowledged-write durability   |
| Shard migration                     | Preserve ownership epoch, sequence and event coverage |
| Java cache loss                     | Reconstruct from PostgreSQL                           |
| Retention interrupted               | Resume the durable lifecycle protocol                 |

Physical retention remains partition-oriented:

- Historical blocks and intraday tiles: event-time cohorts.
- Committed deltas: sealed and fully covered ingestion epochs.
- Receipts: identity epochs governed by a retry/replay contract.
- Obsolete blocks: bounded targeted garbage collection.

A sealed ingestion epoch cannot be removed merely because most active entities have compacted it. Every contribution in that epoch must be accounted for.

Likewise, no reader or compactor may retain references to an expired physical partition after reclamation begins.

# **Part XII — Quantitative feasibility**

## **38. Workload model**

Using the provisional entity fan-out of five:

| Metric                                  | Rate            |
| --------------------------------------- | --------------- |
| Business transactions                   | 10,000/s        |
| Entity contributions                    | 50,000/s        |
| Entity reads, if each entity is queried | 50,000/s        |
| Feature outputs                         | 1,000,000/s     |
| Entity contributions per day            | 4.32 billion    |
| Entity contributions per year           | 1.5768 trillion |

These numbers assume sustained throughput rather than a peak rate during limited business hours.

### **Foreground row operations**

The proposed individual-contribution write protocol performs:

```
1 receipt INSERT
1 delta INSERT
1 entity-head UPDATE
```

At 50,000 contributions/s:

| Operation                              | Illustrative rate  |
| -------------------------------------- | ------------------ |
| Delta inserts                          | 50,000/s           |
| Receipt inserts                        | 50,000/s           |
| Entity-head updates, without batching  | 50,000/s           |
| Total foreground row mutations         | 150,000/s          |
| New primary-index entries from inserts | At least 100,000/s |

This excludes compaction, additional indexes, non-HOT metadata updates, vacuum and replication.

Batching can reduce entity-head updates and commit frequency. It does not remove the two per-contribution insert obligations in this initial schema.

This is a substantial workload even before historical aggregation begins.

## **39. Aggregate-state width**

Assume the feature compiler reduces 100 definitions to a smaller reusable vector containing:

```
8 counts
8 monetary sums
4 minima
4 maxima
```

With 64-bit counts, 128-bit monetary accumulators and 64-bit extrema:

\[ 8(8)+8(16)+4(8)+4(8)=256\text{ bytes} \]

That is the uncompressed vector size, excluding schema identifiers, validity flags and encoding metadata.

### **Aggregate-state bandwidth simulator**

Output features

**100**



Independent intermediate fields

**20**



Average bytes per state field

8 B16 B32 B

Retrieved summaries per entity

**32**



Vector width

# **160** **B**

Summary payload per entity

# **5.0** **KiB**

Field merges per entity, approximately

# **640**

Cluster summary bandwidth

# **256.0** **MB/s**

Assumes 50,000 entity reads/s. Excludes boundary blocks, deltas, SQL protocol overhead and final expression evaluation. Independent-state count is an assumption, not automatically derived from output-feature count.

The number of independent aggregate fields is one of the most important missing measurements in our workload.

A system with 100 outputs derived from 10 shared statistics behaves fundamentally differently from one requiring 100 independent predicates.

## **40. Candidate lookup amplification**

The proposed mixed-radix hierarchy has roughly:

```
Calendar:           9 binary levels
Day → hour:        24-way
Hour → 5m:         12-way
5m → 1m:            5-way
Sub-minute:        up to 26 binary levels
```

A conservative single-interval canonical-cover bound is on the order of:

\[ 2\sum_i(r_i-1) \]

For this candidate hierarchy:

\[ 2(9+23+11+4+26)=146 \]

plus small root/slab-boundary overhead.

Boundary-ancestor discovery introduces further candidate keys.

With five disjoint ranges, a naive implementation may request hundreds of keys for one entity. With many arbitrary endpoints, the worst case becomes considerably larger.

**This is the strongest performance objection against the previous PATA design and this proposed extension.**

Direct addressing solves sequential network traversal. It does not necessarily solve index-probe amplification.

At 50,000 entity reads/s:

| Average candidate probes per entity | Cluster candidate probes/s |
| ----------------------------------- | -------------------------- |
| 10                                  | 500,000                    |
| 32                                  | 1,600,000                  |
| 64                                  | 3,200,000                  |
| 128                                 | 6,400,000                  |
| 512                                 | 25,600,000                 |

A candidate-key probe is not necessarily a physical disk read, but it still consumes executor, index and buffer-management resources.

This motivates sparse sibling packs, shared endpoint planning, collapsed calendar summaries and version-validated caching.

I would set a specific benchmark gate around candidate-probe count and bytes retrieved before approving the mixed-radix hierarchy.

## **41. WAL and write amplification**

Without actual PostgreSQL measurements, WAL size must be treated as a variable.

### **Illustrative WAL sensitivity**

Foreground WAL bytes per contribution

256 B512 B1 KiB2 KiB

Total WAL / foreground WAL factor

**2.0****×**



Foreground WAL

# **25.6** **MB/s**

Total WAL generation

# **51.2** **MB/s**

Daily WAL generated

# **4.42** **TB**

Annual WAL generated

# **1614.6** **TB**

Sensitivity analysis only. Actual WAL depends on PostgreSQL tuple/index changes, full-page images, compression, checkpoint behavior and compaction. Generated WAL is not the same as retained WAL capacity.

Chronon's sparse construction reduces repeated intermediate computation. It does not itself establish a low WAL amplification factor in PostgreSQL.

## **42. Historical storage cost**

At 1.5768 trillion retained entity contributions:

| Encoded bytes per contribution | Annual logical payload |
| ------------------------------ | ---------------------- |
| 16 B                           | 25.23 TB               |
| 32 B                           | 50.46 TB               |
| 64 B                           | 100.92 TB              |
| 128 B                          | 201.83 TB              |
| 256 B                          | 403.66 TB              |

Before replication, indexes, aggregate states, receipts, retained old versions, backups and compaction space.

This is why a long-term storage design must prioritize lossless projection compression and avoid duplicating large original event payloads across entity contributions.

At sustained 10,000 TPS, we are potentially designing a hundreds-of-terabytes storage cluster, not a conventional small PostgreSQL application.

## **43. Hot-entity limits**

For an entity receiving arrival rate \(\lambda_e\), with a hard delta budget \(D_{\max}\):

\[ T_{\max}=\frac{D_{\max}}{\lambda_e} \]

### **Gateway entity compaction budget**

Entity contributions / second

**10,000**



Maximum pending contributions

2561,0244,09616,384

Time before backlog limit is exhausted

# **102.4** **ms**

Assumes no compaction progress and an initially empty overlay.

This establishes the need for hot-entity-specific compaction scheduling.

Entity-affinity sharding scales different entities horizontally. It cannot infinitely scale one entity whose commits are serialized through a single metadata row.

The optimization progression should be:

| Mechanism                      | When justified                                       |
| ------------------------------ | ---------------------------------------------------- |
| Batched writes                 | Commit serialization dominates                       |
| Dedicated bucket placement     | Hot entities interfere with ordinary entities        |
| Cached immutable base          | Repeated historical reads dominate                   |
| Dense ring or FiBA accelerator | In-memory recent aggregation dominates               |
| Multiple entity lanes          | One serialized owner cannot sustain required traffic |

Multiple lanes introduce read fan-out and a more complicated consistency contract. They are a last resort, not a default.

# **Part XIII — Verification and p99.9 latency**

## **44. Focused algorithmic experiment**

I executed a small randomized reference test of the direct-address adaptive binary temporal-cover algorithm.

### **Temporal-cover correctness experiment**

Passed

# **40,000**

Randomized interval comparisons against brute-force aggregation

| COUNT                    | Passed   |
| ------------------------ | -------- |
| SUM                      | Passed   |
| MAX                      | Passed   |
| Duplicate timestamps     | Included |
| Adaptive terminal leaves | Included |

Actual executed Python reference experiment: 200 randomly generated histories, 200 intervals each, using a small binary timestamp domain. This is not a PostgreSQL throughput test, distributed consistency test or proof of the proposed mixed-radix implementation.

The experiment validates the particular sparse-cover mechanism under the tested conditions: canonical summary keys plus terminal boundary-ancestor reconstruction.

It does not validate compaction concurrency, correction handling, storage costs or the 40 ms SLA.

## **45. Benchmark competing representations**

Do not benchmark SMTI in isolation.

| Prototype | Architecture                                                 |
| --------- | ------------------------------------------------------------ |
| A         | Ordinary PostgreSQL entity-first event storage               |
| B         | Chronon-inspired sparse fixed-resolution tiles + exact boundaries |
| C         | Sparse adaptive tiles + individual PostgreSQL rows           |
| D         | Sparse adaptive tiles + packed sibling summaries             |
| E         | D with version-validated historical caching                  |

Only introduce adaptive rings or FiBA after one of these prototypes identifies a clear hot-entity execution bottleneck.

### **Benchmark conditions**

All candidates must use the same:

- PostgreSQL durability guarantees.
- Event history and retention horizon.
- Aggregate semantics.
- Entity distribution.
- Late-event workload.
- Hardware and network environment.
- Compaction and maintenance obligations.

Use the actual feature configuration corpus if available, not a synthetic workload that conveniently consists only of COUNT and SUM.

## **46. Tail-latency contract**

## **Feature retrieval p99.9 target**

# **40 ms**

Feature planning and routing

**2** **ms**

Queueing and connection acquisition

**3** **ms**

Parallel PostgreSQL retrieval

**15** **ms**

Decode and merge

**6** **ms**

Finalize features and respond

**4** **ms**

Headroom

**10** **ms**

Proposed budget, not measured. Synchronous contribution persistence is excluded unless explicitly included in the final API latency contract.

The database retrieval target needs to include all required shard branches, not average individual PostgreSQL response times.

For five shard branches, a conservative branch failure allocation is approximately 0.02% per branch, corresponding to p99.98, before budgeting other stages.

Average latency and p99 are insufficient evidence.

## **47. Adversarial acceptance tests**

| Test                                | Failure it must expose               |
| ----------------------------------- | ------------------------------------ |
| 100 unrelated temporal endpoints    | Candidate lookup explosion           |
| 100 independent predicates          | State-vector explosion               |
| 365-day window with cold cache      | Historical I/O amplification         |
| Single gateway entity               | Serialization and compaction ceiling |
| Identical timestamp burst           | Unbounded boundary-event processing  |
| Uniform historical late arrivals    | Random block rewrite amplification   |
| Sparse one-event-per-day entities   | Metadata and receipt overhead        |
| Compaction interruption             | Missing or duplicated contributions  |
| Concurrent writes and reads         | Stale or mixed-version results       |
| Concurrent partition retirement     | Missing referenced historical data   |
| Failover during commit              | Loss of acknowledged contributions   |
| Replayed event with altered content | Idempotency failure                  |

Track physical measurements:

```
pg_stat_io
pg_stat_wal
pg_stat_statements
EXPLAIN (ANALYZE, BUFFERS, WAL)
Heap/index/TOAST relation sizes
Dead tuples and vacuum activity
Entity lock wait distributions
Compaction backlog and amplification
Java allocation rate and GC pauses
Network bytes per entity request
Candidate probes and selected summary counts
```

Use JMH for algorithm microbenchmarks, jqwik for differential tests, TLA+ for publication and ownership invariants, and open-loop end-to-end load generation for latency measurements.

Run long-duration soak tests so that compaction debt, WAL accumulation, autovacuum and physical retention are included.

# **Part XIV — Final architecture decision**

## **48. Evaluation against the six foundational pillars**

| Pillar                 | Improvement over previous PATA                               | Remaining concern                                 |
| ---------------------- | ------------------------------------------------------------ | ------------------------------------------------- |
| Operational complexity | Avoids separate checkpoint subsystem and persistent rings    | Adaptive index and publication remain custom code |
| Cost                   | Window-independent states and sparse inline leaves           | Receipts and annual retention remain expensive    |
| Performance            | Shared disjoint-band execution and collapsed ranges          | Candidate-probe amplification remains unresolved  |
| Efficiency             | Sparse construction and optional packed sibling layout       | Large packs can amplify TOAST I/O                 |
| Maintenance            | Existing PostgreSQL durability and partition lifecycle       | Metadata vacuum and obsolete-block reclamation    |
| Scalability            | Entity-affinity routing and hot-entity-specific optimizations | Single-entity commit serialization                |

## **49. What to adopt, defer and reject**

**Adopt in the foundational design**

Window-independent IR, shared sufficient statistics, sparse temporal construction, disjoint-range query compilation, exact boundary leaves, committed-delta coverage and atomic PostgreSQL publication.

**Experiment before adoption**

Mixed-radix versus dyadic hierarchy, packed sibling rows, block-local prefix indexes, hot-entity caching, adaptive leaf sizes and specialized correction protocols.

**Defer until demonstrated necessary**

Dedicated historical checkpoints, persistent multi-level overlay runs, DABA Lite, FiBA, adaptive rings and multi-lane hot-entity execution.

**Reject**

Rounded window boundaries, window-specific stored tile duplication, asynchronous-only write visibility, merging cumulative snapshots indiscriminately, unbounded deltas and dense rings for every entity.

## **50. Recommended long-term architecture**

## **SMTI — Sparse Mergeable Temporal Index**

**Feature compiler**

100+ definitions → shared states → disjoint ranges

**Temporal cover planner**

Canonical ranges · sparse boundary discovery

### **Authoritative PostgreSQL shard**

Transactional commit and coverage metadata

**Historical base**

Collapsed calendar summaries

Sparse multi-resolution hops

Adaptive exact blocks

**Committed overlay**

Independent contributions

Late-event insertions

Idempotency receipts

**Sparse compaction builder**

Merge affected regions → atomic publication → reclamation

Native PostgreSQL WAL · MVCC · Recovery

**Shared vector execution**

Merge historical summaries, exact boundaries and committed deltas

Exact velocity features

## **51. Implementation roadmap**

| Phase | Deliverable                                             | Decision gate                                    |
| ----- | ------------------------------------------------------- | ------------------------------------------------ |
| 1     | Window-independent algebra and compiler                 | Demonstrate actual feature-state deduplication   |
| 2     | Sparse temporal construction and exact range cover      | Differential and property tests                  |
| 3     | PostgreSQL individual-row and packed-summary prototypes | Compare physical probes, bytes and WAL           |
| 4     | Committed overlay and atomic compaction                 | Concurrency and crash-recovery verification      |
| 5     | Retention and horizontal routing                        | Stable lifecycle and skew tests                  |
| 6     | Production-scale benchmark                              | 10,000 TPS and p99.9 ≤ 40 ms                     |
| 7     | Optional hot-entity accelerators                        | Demonstrated improvement over the minimal engine |

## **52. Unresolved risks and research limitations**

The most consequential unresolved issues are:

**1. PostgreSQL lookup amplification.** Even an elegant temporal algorithm may require too many relational index lookups. Packed sibling summaries could improve this, but their actual I/O behavior is unmeasured.

**2. Single-entity serialization.** The entity-head commit protocol is simple and defensible, but may not handle extreme gateway traffic without batching or a redesigned lane protocol.

**3. Historical corrections.** Exact late insertions are supported by the proposed invariant. Arbitrary event replacement and retraction require additional implementation and verification.

**4. Storage economics.** At 1.5768 trillion provisional annual contributions, the cost of receipt records, indexes and replicated storage could outweigh the benefits of the aggregate index.

**5. Feature complexity.** The actual independent-state count, predicate distribution and distinct temporal endpoints are unknown. These determine the real read and memory costs.

I have chosen to keep PostgreSQL metadata mutable, use canonical multi-day summaries instead of a separate checkpoint subsystem, and make rings and IBM sliding-window algorithms optional. These are architectural decisions made for simplicity and consistency, not requirements you explicitly mandated.

The Chronon source inspection and the small randomized algorithmic experiment were completed. The full streaming call path, mixed-radix implementation, PostgreSQL schema execution, formal distributed correctness and production benchmarks remain unverified.

## **Final recommendation**

The best direction is not PostgreSQL LSM plus Chronon plus a temporal ring.

It is a smaller architecture built around three fundamental principles:

**Store window-independent mergeable information. Persist it in sparse, exact temporal structures. Publish its coverage transactionally.**

Chronon's architecture provides strong evidence for the first two mechanisms. PostgreSQL supplies the transactional foundations for the third.

Our adaptive boundary representation bridges the gap between Chronon's resolution-based aggregation and the exact arbitrary event-time semantics required by fraud detection.

I would prioritize the aggregate compiler and shared read algorithm before implementing more sophisticated compaction machinery. If those mechanisms cannot keep PostgreSQL retrieval comfortably within the allocated latency budget, adding rings, checkpoints and additional LSM levels will only make an already expensive architecture more difficult to maintain.

The final test of this design is not architectural sophistication. It is whether the smallest implementation can sustain **10,000 TPS, 100+ exact features and p99.9 ≤ 40 ms**, with immediate committed-write visibility and a stable maintenance workload.