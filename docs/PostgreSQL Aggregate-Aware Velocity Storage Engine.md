# **PostgreSQL Aggregate-Aware Velocity Storage Engine**

**Design status:** Architecture specification, pending correctness verification and performance benchmarks.

The architectural objective is to sustain 10,000 business TPS, calculate 100+ exact velocity features per transaction, and achieve **p99.9 ≤ 40 ms**, while keeping standard PostgreSQL as the authoritative database.

I would make one significant change to the previous design: **replace pointer-based temporal tree traversal with directly addressable adaptive temporal tiles**.

This retains the advantages of aggregate-aware trees without requiring a database network round trip for every tree level.

The engine combines:

- Adaptive hierarchical temporal tiling.
- Immutable, independently addressable event blocks.
- Transactional current-state directories.
- Bounded committed deltas.
- Shared execution of overlapping feature windows.
- Stable virtual-bucket routing across PostgreSQL primary shards.

The storage engine should be append-oriented, not dogmatically append-only. Small, carefully controlled metadata updates are preferable to building a second transaction-management system inside PostgreSQL.

## **1. Architectural requirements**

| Requirement                  | Design contract                                        |
| ---------------------------- | ------------------------------------------------------ |
| Database                     | Standard PostgreSQL                                    |
| Application runtime          | Java                                                   |
| Business throughput          | 10,000 TPS sustained                                   |
| Entity fan-out               | Provisionally 5                                        |
| Entity write throughput      | 50,000 contributions/s                                 |
| Entity read throughput       | Up to 50,000 reads/s under the assumed workload        |
| Feature evaluation           | 100+ features per transaction                          |
| Retrieval latency            | p99.9 ≤ 40 ms                                          |
| Event-time windows           | Arbitrary intervals, 1 minute–365 days                 |
| Freshness                    | Subsequent reads include acknowledged committed writes |
| Ordering                     | Out-of-order event arrival supported                   |
| Consistency                  | Strict per-entity consistency                          |
| Horizontal scaling           | Independent PostgreSQL primary shards                  |
| Retention                    | Physical partition reclamation                         |
| Additional durable databases | None                                                   |

### **Important scope boundary**

Exactness does not automatically imply that every possible user-defined aggregation can meet the same latency SLA.

COUNT, SUM, MIN, MAX, AVG and registered conditional aggregates have bounded, mergeable states.

Exact arbitrary distinct counts, arbitrary percentiles, newly introduced predicates and order-dependent feature expressions may require significantly more information and computation.

The 40 ms SLA must apply to a formally defined feature capability set and workload envelope. Otherwise, it is not a defensible engineering requirement.

## **2. System architecture**

**Fraud Transaction Management System**

Transaction processing · rules · model inference

### **Java Velocity Engine**

Feature compiler

Entity resolver

Shared interval planner

Aggregate vector engine

Transactional ingestion

Shard router

**Virtual bucket placement map**

Entity → stable bucket → primary shard

#### **Shard 01**

PostgreSQL primary

Entity head

Committed delta

Calendar tiles

Intraday tiles

Event blocks

Receipts

WAL replication

Standby

#### **Shard 02**

PostgreSQL primary

Entity head

Committed delta

Calendar tiles

Intraday tiles

Event blocks

Receipts

WAL replication

Standby

#### **Shard N**

PostgreSQL primary

Entity head

Committed delta

Calendar tiles

Intraday tiles

Event blocks

Receipts

WAL replication

Standby

#### **Background maintenance plane**

Compaction scheduler

Immutable block builder

Retention coordinator

Obsolete block reclamation

Shard migration

Integrity verification

The Java services are stateless with respect to authoritative feature data. They may cache immutable blocks and compiled feature plans, but PostgreSQL remains the source of truth.

Kafka may provide ingestion transport and replay. It must not become an alternative source of committed feature-state visibility.

### **What we deliberately do not build**

PostgreSQL already provides transaction atomicity, crash recovery, WAL, MVCC, buffer management and replication facilities. Reimplementing those mechanisms would dramatically increase correctness and maintenance risks.

Our custom implementation is restricted to temporal indexing, aggregate algorithms, block encoding, compaction policy and shard routing.

# **Part I — Storage algorithms and physical layout**

## **3. Separate horizontal placement from temporal storage**

There are four independent organizational dimensions.

| Dimension      | Purpose                                    |
| -------------- | ------------------------------------------ |
| Virtual bucket | Stable routing and migration               |
| Physical shard | Horizontal compute and storage capacity    |
| Time cohort    | Physical retention and partition lifecycle |
| Aggregate tile | Efficient exact temporal query execution   |

A virtual bucket must never be confused with a PostgreSQL partition.

Entity identity determines the shard. Event time determines the retention cohort. Aggregate tiles determine the query access path.

### **Stable routing**

```
int bucketId = hash64(
    tenantId,
    entityType,
    entityId
) & (virtualBucketCount - 1);

Shard shard = placementMap.get(bucketId);
```

I would benchmark 4,096–16,384 virtual buckets initially. The final count should be selected from migration granularity, skew and placement metadata requirements.

Adding physical PostgreSQL servers does not change the bucket calculation.

Instead, selected buckets migrate to new owners.

Do not create a PostgreSQL table or partition for every virtual bucket. Doing so would multiply the relation count without necessarily improving performance.

## **4. Two-level temporal aggregation**

The design separates long-window aggregation from fine-grained event-time aggregation.

Calendar tiles handle complete days; intraday tiles handle arbitrary timestamp boundaries.

### **Level A: calendar index**

Organize complete days into aligned binary time ranges.

Conceptual tile durations:

| Level | Duration |
| ----- | -------- |
| 0     | 1 day    |
| 1     | 2 days   |
| 2     | 4 days   |
| 3     | 8 days   |
| 4     | 16 days  |
| 5     | 32 days  |
| 6     | 64 days  |
| 7     | 128 days |
| 8     | 256 days |
| 9     | 512 days |

A 365-day window spans at most two aligned 512-day slabs.

We use an **adaptive** representation: a sparse calendar subtree can terminate in a leaf containing a small, bounded collection of populated daily summaries. It does not need to materialize every possible ancestor and descendant.

### **Level B: intraday index**

Each UTC day has an independent temporal index.

Use microseconds since the beginning of that day as the canonical temporal coordinate. This matches PostgreSQL's usual microsecond timestamp precision.

A day contains:

\[ 86{,}400{,}000{,}000 \]

microsecond ticks.

A binary tree covering a padded domain of \(2^{37}\) ticks therefore accommodates the entire day.

This is a logical address space, **not a preallocated array of 137 billion tiles**. Only populated nodes of the adaptive tree exist.

For a workload whose timestamps have verified millisecond precision, a smaller temporal domain can be used. We must not discard timestamp precision merely to make indexing cheaper.

## **5. Directly addressable tiles**

A conventional tree stores pointers to child pages.

That creates sequential lookups:

```
Fetch root
  → Fetch child
    → Fetch grandchild
      → Fetch leaf
```

Instead, assign every potential temporal tile a deterministic address:

```
(day, depth, slot)
```

For a root domain of size \(2^H\):

\[ width(d)=2^{H-d} \]

\[ start(d,s)=s\times width(d) \]

A tile address therefore uniquely identifies its temporal interval without consulting a parent.

Tile addresses are calculated before database access. The illustrated interval uses tiles 2:1 and 3:4.

Java can calculate the canonical tile addresses for an arbitrary interval, and PostgreSQL can retrieve them as a batch.

This is the major latency-oriented departure from the earlier pointer-based tree architecture.

## **6. Adaptive density: sparse versus hot entities**

A fully materialized hierarchy would be disastrous for sparse entities.

Suppose one account generates only one transaction per day. Creating 37 intraday summaries and another nine calendar summaries for that single event would produce unnecessary write and storage amplification.

The adaptive tree avoids that.

**Sparse account**

5 events in a dayOne summary, one event block. No empty tiles or unnecessary branches.

**Gateway merchant**

Millions of events in a daySubdivide only where data density requires smaller blocks.

### **Split rule**

A terminal tile splits if either limit is exceeded:

```
event_count > MAX_LEAF_EVENTS

OR

encoded_bytes > MAX_LEAF_BYTES
```

Provisional prototype parameters:

| Parameter                    | Starting value      |
| ---------------------------- | ------------------- |
| Maximum ordinary leaf events | 256                 |
| Maximum encoded leaf bytes   | 8–16 KiB            |
| Calendar terminal entries    | 8–16 populated days |
| Intraday branching factor    | 2                   |
| Logical timestamp resolution | 1 microsecond       |

These values are tunable through experiments, not arbitrary production recommendations.

### **Critical edge case: identical timestamps**

Millions of transactions may share one timestamp, especially if upstream systems truncate timestamps.

A time-based tree cannot subdivide below a single timestamp tick.

At that point, use a special **timestamp atom**:

```
Timestamp atom
  ├── Aggregate summary for all events at this tick
  ├── Immutable raw chunk 1
  ├── Immutable raw chunk 2
  └── Immutable raw chunk N
```

A timestamp-only half-open window either includes the complete atom or excludes it.

Consequently, supported aggregates can consume the atom summary without reading millions of raw events.

The raw chunks remain available for feature backfills, investigation and corrections.

This optimization is only valid if window boundaries are defined by timestamp, rather than by an additional transaction-sequence tie-breaker.

# **Part II — PostgreSQL schemas**

## **7. Logical data model**

Logical relationships. Not all references should be implemented as cross-partition foreign keys; transactional publication enforces the storage invariants.

There are two types of physical data:

| Type                             | Examples                                  | Mutation policy |
| -------------------------------- | ----------------------------------------- | --------------- |
| Authoritative payload            | Deltas, event blocks, receipts            | Append-oriented |
| Transactional index and metadata | Entity heads, tile directories, ownership | Bounded updates |

This distinction is essential. We get immutable event storage without sacrificing PostgreSQL's native transactional consistency.

## **8. Control tables**

### **8.1 Shard state**

```
CREATE SCHEMA velocity;

CREATE TABLE velocity.shard_state (
    singleton          boolean PRIMARY KEY DEFAULT true,
    retention_cutoff   timestamptz NOT NULL,
    retention_epoch    bigint NOT NULL,
    active_ingest_epoch bigint NOT NULL,

    CHECK (singleton)
);
```

`retention_cutoff` is the logical earliest supported event time.

`retention_epoch` changes when retention advances. A compactor building against an older epoch must revalidate its work before publication.

### **8.2 Bucket ownership**

```
CREATE TABLE velocity.bucket_owner (
    bucket_id         integer PRIMARY KEY,
    ownership_epoch   bigint NOT NULL,
    status            smallint NOT NULL,

    CHECK (status IN (0, 1, 2))
);
```

Status semantics:

```
0 = ACTIVE
1 = DRAINING
2 = INACTIVE
```

Every authoritative read and write validates the expected ownership epoch.

A stale routing cache cannot silently accept writes on a former shard owner.

### **8.3 Entity head**

```
CREATE TABLE velocity.entity_head (
    bucket_id        integer NOT NULL,
    tenant_id        bigint  NOT NULL,
    entity_id        bigint  NOT NULL,

    state_version    integer NOT NULL,

    last_seq         bigint NOT NULL DEFAULT 0,
    covered_seq      bigint NOT NULL DEFAULT 0,
    generation       bigint NOT NULL DEFAULT 0,
    pending_bytes    bigint NOT NULL DEFAULT 0,

    PRIMARY KEY (
        bucket_id,
        tenant_id,
        entity_id
    ),

    CHECK (covered_seq <= last_seq),
    CHECK (pending_bytes >= 0)
) WITH (fillfactor = 80);
```

The `fillfactor` is an initial experimental setting, intended to provide space for metadata updates. It is not a guaranteed optimization.

Important semantics:

- `last_seq`: highest committed per-entity contribution sequence.
- `covered_seq`: highest sequence accounted for by published historical storage.
- `generation`: compare-and-swap version for compaction publication.
- `state_version`: currently active aggregate-state schema.
- `pending_bytes`: bounded size of the uncompacted overlay.

Do not index frequently updated sequence and generation columns unless a measured access pattern requires it.

## **9. Immutable data tables**

### **9.1 Committed delta**

```
CREATE TABLE velocity.event_delta (
    ingest_epoch    bigint NOT NULL,

    bucket_id       integer NOT NULL,
    tenant_id       bigint NOT NULL,
    entity_id       bigint NOT NULL,

    seq             bigint NOT NULL,
    event_id        uuid NOT NULL,
    event_time      timestamptz NOT NULL,
    state_version   integer NOT NULL,

    projection      bytea NOT NULL,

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

The delta is immediately authoritative after commit.

Its payload is a compact event projection, not necessarily the entire financial transaction.

For example:

```
record VelocityProjection(
    long amountMinorUnits,
    int currencyId,
    int channelId,
    int transactionType,
    int status,
    long counterpartyId
) {}
```

The projection schema must retain every attribute required for supported feature definitions and their expected future backfills.

A future feature that depends on a discarded attribute cannot be reconstructed exactly.

### **9.2 Immutable event blocks**

```
CREATE SEQUENCE velocity.block_id_seq;

CREATE TABLE velocity.event_block (
    cohort_day       date NOT NULL,

    bucket_id        integer NOT NULL,
    tenant_id        bigint NOT NULL,
    entity_id        bigint NOT NULL,

    block_id         bigint NOT NULL DEFAULT
                     nextval('velocity.block_id_seq'),

    event_count      integer NOT NULL,
    min_tick         bigint NOT NULL,
    max_tick         bigint NOT NULL,

    atom_tick        bigint,

    format_version   smallint NOT NULL,
    checksum         bigint NOT NULL,
    payload          bytea NOT NULL,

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

For ordinary terminal leaves, a tile references a single immutable block.

Timestamp atoms can reference multiple raw chunks through their atom key.

```
CREATE INDEX event_block_atom_idx
ON velocity.event_block (
    cohort_day,
    bucket_id,
    tenant_id,
    entity_id,
    atom_tick
)
WHERE atom_tick IS NOT NULL;
```

The atom-chunk index is not used by ordinary feature queries.

### **9.3 Idempotency receipts**

```
CREATE TABLE velocity.event_receipt (
    origin_day       date NOT NULL,

    bucket_id        integer NOT NULL,
    tenant_id        bigint NOT NULL,
    entity_id        bigint NOT NULL,

    event_id         uuid NOT NULL,
    seq              bigint NOT NULL,
    content_hash     bytea NOT NULL,

    PRIMARY KEY (
        origin_day,
        bucket_id,
        tenant_id,
        entity_id,
        event_id
    )
)
PARTITION BY RANGE (origin_day);
```

The origin day is part of a stable event identity contract. It must not change when event timestamps are corrected.

Receipts are potentially one of the largest costs in this design.

If Kafka source positions can provide a compact and provably correct deduplication protocol, benchmark that alternative. Source-offset deduplication alone cannot detect a business event resubmitted with a new Kafka offset.

## **10. Aggregate-aware index tables**

### **10.1 Intraday tiles**

```
CREATE TABLE velocity.day_tile (
    cohort_day       date NOT NULL,

    bucket_id        integer NOT NULL,
    tenant_id        bigint NOT NULL,
    entity_id        bigint NOT NULL,
    state_version    integer NOT NULL,

    depth            smallint NOT NULL,
    slot             bigint NOT NULL,

    kind             smallint NOT NULL,
    event_count      bigint NOT NULL,

    aggregate_state  bytea NOT NULL,

    block_id         bigint,
    atom_tick        bigint,

    PRIMARY KEY (
        cohort_day,
        bucket_id,
        tenant_id,
        entity_id,
        state_version,
        depth,
        slot
    ),

    CHECK (depth BETWEEN 0 AND 37),
    CHECK (slot >= 0),
    CHECK (kind IN (0, 1, 2)),

    CHECK (
        (kind = 0 AND block_id IS NULL
                  AND atom_tick IS NULL)
        OR
        (kind = 1 AND block_id IS NOT NULL
                  AND atom_tick IS NULL)
        OR
        (kind = 2 AND block_id IS NULL
                  AND atom_tick IS NOT NULL)
    )
)
PARTITION BY RANGE (cohort_day);
```

The tile kinds are:

| Kind | Meaning                 | Query behavior                      |
| ---- | ----------------------- | ----------------------------------- |
| 0    | Internal aggregate tile | Consume summary when fully covered  |
| 1    | Terminal event block    | Summary or exact boundary filtering |
| 2    | Timestamp atom          | Entire summary included or excluded |

The table contains the **currently published** version of each logical tile.

Historical block payloads are immutable. The tile directory itself uses ordinary PostgreSQL MVCC updates.

This avoids an expensive design where every query must discover the latest valid generation independently for every tile.

### **10.2 Calendar tiles**

```
CREATE TABLE velocity.calendar_tile (
    bucket_id        integer NOT NULL,
    tenant_id        bigint NOT NULL,
    entity_id        bigint NOT NULL,
    state_version    integer NOT NULL,

    slab_start       date NOT NULL,
    depth            smallint NOT NULL,
    slot             integer NOT NULL,

    kind             smallint NOT NULL,
    populated_days   integer NOT NULL,

    aggregate_state  bytea NOT NULL,
    day_entries      bytea,

    PRIMARY KEY (
        bucket_id,
        tenant_id,
        entity_id,
        state_version,
        slab_start,
        depth,
        slot
    ),

    CHECK (depth BETWEEN 0 AND 9),
    CHECK (kind IN (0, 1)),

    CHECK (
        (kind = 0 AND day_entries IS NULL)
        OR
        (kind = 1 AND day_entries IS NOT NULL)
    )
);
```

Calendar leaf entries contain a compact collection of daily summaries.

For example:

```
CalendarLeaf {
    2026-11-28 -> AggregateVector
    2026-11-29 -> AggregateVector
    2026-12-01 -> AggregateVector
}
```

An account with only a few populated days does not need a large calendar tree.

Both the calendar directory and intraday index must be updated in the same compaction publication transaction.

## **11. Physical PostgreSQL partition strategy**

event_delta

Partition by ingestion epoch

Epoch 100

Epoch 101

Epoch 102

event_block

Partition by UTC event day

Nov 29

Nov 30

Dec 1

day_tile

Partition by UTC event day

Nov 29

Nov 30

Dec 1

event_receipt

Partition by immutable identity day

Day A

Day B

Day C

Example:

```
CREATE TABLE velocity.event_block_20261201
PARTITION OF velocity.event_block
FOR VALUES FROM ('2026-12-01')
             TO ('2026-12-02');

CREATE TABLE velocity.day_tile_20261201
PARTITION OF velocity.day_tile
FOR VALUES FROM ('2026-12-01')
             TO ('2026-12-02');

CREATE TABLE velocity.event_delta_e1000
PARTITION OF velocity.event_delta
FOR VALUES FROM (1000) TO (1001);
```

Start with daily historical partitions, but benchmark weekly or monthly physical partitions as an alternative.

Daily partitions reduce physical retention delay. Larger partitions reduce catalog and partition-management costs.

The logical day tile remains independent of the chosen physical partition granularity.

PostgreSQL supports partition removal and concurrent partition detachment, subject to locking and other restrictions. We must exploit those mechanisms without assuming retention is free of foreground interference. 

postgresql.org



# **Part III — Exact feature computation**

## **12. Aggregate-state representation**

Do not store one aggregate state for every feature and window combination.

For example, 100 features may compile down to:

```
12 independent aggregate states
18 distinct time intervals
100 output expressions
```

The actual reduction depends on the configured feature definitions.

### **Example**

| Feature            | Reusable state                     |
| ------------------ | ---------------------------------- |
| `SUM(amount, 5m)`  | Amount sum                         |
| `SUM(amount, 24h)` | Same amount-sum state              |
| `AVG(amount, 24h)` | Amount sum + non-null amount count |
| `COUNT(ATM, 7d)`   | ATM predicate count                |
| `SUM(ATM, 7d)`     | ATM predicate sum                  |
| `MAX(amount, 1h)`  | Maximum amount                     |

Java aggregate algebra:

```
interface AggregateAlgebra<E, S, R> {

    S identity();

    S lift(E event);

    S merge(S left, S right);

    R finish(S state);
}
```

For subtractable states:

```
interface InvertibleAggregate<E, S, R>
        extends AggregateAlgebra<E, S, R> {

    S subtract(S total, S prefix);
}
```

Use primitive arrays or packed vectors for hot-path execution rather than allocating separate Java aggregate objects for every feature, tile and event.

```
final class AggregateVector {
    long[] integerStates;
    long[] validityBits;
}
```

The numerical contract matters:

- Monetary amounts use an exact fixed-point representation.
- Currency normalization must be explicit.
- Accumulators must have a proven overflow bound or use wider arithmetic.
- Empty states and null values must have defined behavior.
- Variance and standard deviation require explicit precision and rounding semantics.

Exact event membership and exact monetary arithmetic are separate correctness properties.

## **13. Compile overlapping windows into shared work**

Consider six windows ending at the same event time:

Illustrative timeline, not to scale. Each disjoint range contributes to multiple overlapping windows.

The planner divides the requested windows into disjoint temporal ranges.

Then:

```
5m   = S6
1h   = S5 + S6
24h  = S4 + S5 + S6
7d   = S3 + S4 + S5 + S6
30d  = S2 + ... + S6
365d = S1 + ... + S6
```

For additive states, use prefix or suffix aggregation.

For MIN/MAX and other associative but non-invertible aggregates, use a shared suffix merge when the windows have the same end time.

For general overlapping intervals with different endpoints, use a small in-memory aggregate tree over the disjoint ranges.

The important result is that each disjoint range is calculated once. We do not execute 100 independent PostgreSQL queries.

## **14. Exact interval decomposition**

Define event-time intervals as:

\[ [start,end) \]

For a request spanning 365 days:

The complete days use the calendar index.

The partial days use the intraday index.

Only partially intersecting terminal leaves require decoding exact event projections.

### **Direct-address range-cover algorithm**

```
void cover(
    int depth,
    long slot,
    long tileStart,
    long tileEnd,
    long from,
    long to,
    List<TileKey> keys
) {
    if (tileEnd <= from || tileStart >= to) {
        return;
    }

    if (from <= tileStart && tileEnd <= to) {
        keys.add(new TileKey(depth, slot));
        return;
    }

    long mid = tileStart + (tileEnd - tileStart) / 2;

    cover(depth + 1, slot * 2,
          tileStart, mid, from, to, keys);

    cover(depth + 1, slot * 2 + 1,
          mid, tileEnd, from, to, keys);
}
```

This runs in Java over the logical address space. It does not traverse PostgreSQL rows recursively.

An iterative dyadic-cover implementation should also be benchmarked.

### **The sparse-tree problem**

A canonical tile key might not exist because the corresponding region belongs to a larger terminal leaf.

Simply interpreting every missing tile as zero would be incorrect.

The query planner must request two groups of keys:

```
1. Maximal canonical tiles fully inside the interval.

2. Ancestor keys containing the interval's
   first and last timestamp ticks.
```

The second group discovers terminal leaves that overlap an interval boundary.

The query then combines:

- Existing fully covered canonical summaries.
- Exact filtered contributions from partially intersecting terminal leaves.
- No contribution for genuinely empty regions.

A terminal leaf must not simultaneously have materialized descendants.

This invariant prevents double counting.

The benefit is that even an adaptive tree can be queried using predetermined addresses.

### **Complexity bound**

For a binary temporal domain with height \(H\), a continuous interval has at most approximately \(2H\) maximal canonical tiles and at most two boundary paths.

For an intraday tree with microsecond precision, \(H=37\).

The real number of requested keys must be deduplicated across windows. The bound is on logical candidate keys, not physical PostgreSQL page reads.

For one interval, at most two ordinary terminal event leaves need partial processing, each bounded by the configured event-count and byte limits.

This does not establish a constant-time query or a 40 ms latency guarantee. It provides a finite, workload-independent bound on ordinary boundary-event processing for the supported aggregate family.

## **15. Worked exact-query example**

Assume these events have already been compacted into historical tiles.

| Sequence | Event time | Amount |
| -------- | ---------- | ------ |
| 1        | 09:20:00   | 100    |
| 2        | 10:04:00   | 20     |
| 3        | 10:06:00   | 30     |
| 4        | 10:09:00   | 50     |

A new event arrives out of order:

```
Sequence: 5
Event time: 10:05:40
Amount: 40
```

It is committed to PostgreSQL but has not been compacted.

### **Interactive committed-write simulation**

Illustrative timeline, not to scale. Query as of 10:10:30.

Late event committed

Compaction published

Historical coverage

# **4**

covered_seq

Pending delta events

# **1**

| Feature  | Historical | Delta | Result  |
| -------- | ---------- | ----- | ------- |
| 5m SUM   | 80         | 40    | **120** |
| 5m COUNT | 2          | 1     | **3**   |
| 1h SUM   | 200        | 40    | **240** |
| 1h COUNT | 4          | 1     | **5**   |

Notice that compaction changes where the event is represented, but never changes the feature result.

That is the required invariant.

# **Part IV — Transaction processing and read execution**

## **16. Synchronous ingestion protocol**

1. **Resolve transaction contributions**

   Produce one projection for each affected entity.

2. **Group by authoritative shard**

   Use the virtual bucket placement map.

3. **Acquire transaction fences**

   Validate shard ownership, retention and the active ingestion epoch.

4. **Lock entity head**

   Serialize sequence allocation for the same entity.

5. **Check receipt and admission limits**

   Detect retries and prevent unbounded delta accumulation.

6. **Append durable records**

   Write receipts and committed delta contributions.

7. **Advance entity sequence**

   Update `last_seq` and `pending_bytes` within the same transaction.

8. **Commit PostgreSQL**

   Return success only after the required durability acknowledgment.

### **Core transaction pseudocode**

```
WriteResult append(EntityBatch batch) {

    return transaction.execute(tx -> {

        tx.acquireMaintenanceFence();

        tx.validateOwnership(
            batch.bucketId(),
            batch.ownershipEpoch()
        );

        tx.validateRetention(batch);
        long epoch = tx.lockActiveIngestEpoch();

        EntityHead head =
            tx.lockEntityHead(batch.entityKey());

        List<Contribution> accepted =
            tx.deduplicate(batch);

        enforcePendingBudget(head, accepted);

        long sequence = head.lastSeq();

        for (Contribution event : accepted) {
            sequence++;

            tx.insertReceipt(event, sequence);

            tx.insertDelta(
                event,
                sequence,
                epoch
            );
        }

        tx.updateEntityHead(
            sequence,
            encodedBytes(accepted)
        );

        return new WriteResult(sequence);
    });
}
```

This pseudocode assumes the transaction executor commits before returning the result.

In implementation, perform batch inserts rather than issuing a separate JDBC network call for every receipt and delta row.

### **The sequence rule**

A per-entity sequence must be advanced transactionally.

```
Committed sequence: 101, 102, 103, 104

Next transaction:
    Append 105
    Update last_seq = 105
    COMMIT
```

If that transaction rolls back, both its contribution and sequence advancement roll back.

We must not substitute PostgreSQL sequence allocation, timestamps or transaction IDs for this contiguous committed prefix.

## **17. Kafka integration**

Kafka transaction input

Java consumer and entity routing

PostgreSQL commit

Acknowledge completed Kafka offsets

A Kafka offset is acknowledged only after the corresponding required PostgreSQL contributions have committed.

If a consumer crashes after PostgreSQL commits but before acknowledging Kafka, replay resolves through the idempotency protocol.

Offset acknowledgments must represent a contiguous completed prefix per Kafka partition. Taking the maximum completed offset is unsafe when processing records concurrently.

For synchronous fraud processing, an API that promises immediate feature visibility cannot return success merely because it published a Kafka message.

## **18. Read-path execution**

The earlier design performed several Java-to-PostgreSQL calls.

For the 40 ms requirement, I would introduce a narrowly scoped **server-side retrieval function** using standard SQL or PL/pgSQL.

It is a retrieval mechanism, not a second storage engine.

```
fetch_plan(
    entity_keys,
    ownership_epochs,
    calendar_tile_keys,
    calendar_boundary_keys,
    intraday_tile_keys,
    intraday_boundary_keys,
    requested_intervals
)
```

The function returns:

```
Entity commit boundary
+
Published aggregate summaries
+
Partially intersecting terminal blocks
+
Uncompacted committed projections
```

Java performs decoding, shared aggregation and feature expression evaluation.

### **Why a retrieval function?**

It eliminates sequential application network calls for:

```
Read entity head
→ Read calendar index
→ Read day index
→ Read boundary blocks
→ Read delta
```

Those operations can occur inside a single database retrieval statement, under one consistent snapshot.

PostgreSQL documents that read-only `STABLE` functions use the snapshot of their calling query. This provides an appropriate mechanism for a consistent multi-table retrieval function. 

postgresql.org



### **Snapshot protocol**

Conceptually:

```
BEGIN READ ONLY;

SELECT pg_advisory_xact_lock_shared(:maintenance_key);

SELECT *
FROM velocity.fetch_plan(:request);

COMMIT;
```

Use `READ COMMITTED` for this sequence, with all actual feature-data retrieval performed by the single `fetch_plan` statement.

This allows the retrieval statement to acquire a fresh snapshot after the maintenance gate is acquired.

Alternatively, use a fresh `REPEATABLE READ` snapshot for a multi-statement read, provided the maintenance fence has already been acquired. PostgreSQL's repeatable-read snapshot is stable across successive queries. 

postgresql.org



The commands can potentially be pipelined or submitted together. The actual JDBC protocol and transaction-management behavior must be verified; multiple SQL statements do not automatically imply a single network exchange.

## **19. Batched tile retrieval**

Avoid thousands of individual SQL point queries.

Conceptually, the query accepts a relation of requested keys:

```
WITH requested AS (
    SELECT *
    FROM unnest(
        :cohort_days::date[],
        :depths::smallint[],
        :slots::bigint[]
    ) AS r(cohort_day, depth, slot)
)
SELECT
    r.cohort_day,
    r.depth,
    r.slot,
    t.kind,
    t.aggregate_state,
    t.block_id,
    t.atom_tick
FROM requested r
JOIN velocity.day_tile t
  ON t.cohort_day = r.cohort_day
 AND t.depth = r.depth
 AND t.slot = r.slot
WHERE t.bucket_id = :bucket
  AND t.tenant_id = :tenant
  AND t.entity_id = :entity
  AND t.state_version = :state_version;
```

For a real implementation, the retrieval function also needs:

1. Classification of canonical and boundary-ancestor requests.
2. Selection of partially intersecting terminal leaves.
3. Deduplication of requested block IDs.
4. Explicit day predicates or suitable parameterized plans to enable partition pruning.
5. Retrieval of only the committed delta sequence range.

These SQL statements are illustrative access patterns, not a completed executable retrieval-function implementation.

Use `EXPLAIN (ANALYZE, BUFFERS)` to confirm that PostgreSQL actually performs targeted indexed access. Passing a list of logical keys is insufficient if the resulting execution plan scans unrelated partitions.

## **20. Multi-entity request execution**

For a transaction involving five entities:

Group entities by owner shard and issue requests concurrently. Three shard calls in this example, not five sequential entity calls.

```
Map<Shard, List<EntityPlan>> plans =
    planner.groupByShard(request);

return parallelExecutor.execute(plans)
    .thenApply(featureMerger::combine);
```

Use bounded concurrency and separate database connection pools per shard.

Unlimited parallel requests are not a scaling strategy. They move saturation into PostgreSQL connection queues and increase tail latency.

### **Cross-entity atomicity**

Separate shard reads may observe different commit snapshots.

This design provides strict per-entity consistency, not a global transaction-wide snapshot across all five entities.

If fraud rules require atomic visibility of all contributions from a business transaction, we must either co-locate those entities or introduce distributed transaction coordination. That is a separate and expensive requirement.

## **21. Current-transaction inclusion**

There are three distinct serving semantics.

| Mode                       | Meaning                                                      |
| -------------------------- | ------------------------------------------------------------ |
| Read-before-write          | Evaluate previously committed history                        |
| Read-after-write           | Persist current contribution, then evaluate committed history |
| Atomic evaluate-and-append | Serialize evaluation and append for one entity               |

For example, if two concurrent transactions both evaluate an account before either writes, they may both observe the same previous history.

Read-your-writes does not prevent this race.

An atomic evaluate-and-append mode must hold the entity-head lock while evaluating the relevant feature state and writing the contribution. That provides a stronger decision contract, but extends lock duration and reduces hot-key throughput.

My proposed default is to define this as an explicit API mode rather than silently imposing it on every feature read.

Also, a half-open window ending at the current event timestamp excludes events at that exact timestamp. Including the current event requires explicit endpoint semantics or a defined request-local contribution overlay.

# **Part V — Compaction and retention**

## **22. Compaction state machine**

### **Compaction example**

An entity has:

```
generation  = 38
covered_seq = 10500
last_seq    = 10580
```

The compactor captures sequences 10501–10580.

Those 80 contributions may affect three historical days.

The compactor:

- Reads the existing affected terminal blocks.
- Sorts new contributions by event time.
- Merges them into the correct leaves.
- Splits oversized leaves.
- Recomputes changed ancestor summaries.
- Recomputes the affected calendar summaries.

It does not rebuild all 365 days of data.

### **Atomic publication**

The publication transaction must perform all these changes atomically:

```
BEGIN;

-- Acquire entity lock and validate captured generation.

-- Insert new immutable event blocks.

-- Insert/update/remove affected intraday tile entries.

-- Insert/update/remove affected calendar tile entries.

-- Record obsolete block identities.

UPDATE velocity.entity_head
SET
    covered_seq = :captured_seq,
    generation = generation + 1,
    pending_bytes = pending_bytes - :captured_bytes
WHERE bucket_id = :bucket
  AND tenant_id = :tenant
  AND entity_id = :entity
  AND generation = :expected_generation
  AND covered_seq = :expected_coverage
  AND state_version = :expected_state_version
  AND last_seq >= :captured_seq;

-- Exactly one row must be updated.

COMMIT;
```

Ownership and retention epochs must also be validated under the appropriate transaction fences.

If any validation fails, roll back publication and rebuild against the new state.

A concurrent writer may advance `last_seq` while the compactor builds. That is acceptable. It may not change the already captured committed prefix.

## **23. MVCC replaces per-generation manifests**

This is an important simplification.

The previous design proposed retaining many tile generations and selecting the correct generation at read time.

I would reject that as the initial implementation.

Instead:

**Reader A**

Snapshot before compaction commit

Old current-tile version

Immutable block 501

Old coverage + original delta

**Reader B**

Snapshot after compaction commit

New current-tile version

Immutable block 637

New coverage + remaining delta

PostgreSQL MVCC already provides version visibility.

Use it.

The entity generation is a publication-concurrency mechanism, not part of every tile's query key.

This removes version-resolution joins and prevents the index from accumulating every historical tile version as live application data.

The cost is ordinary PostgreSQL metadata updates and vacuum activity. That is a reasonable trade-off until measurements prove otherwise.

## **24. Compaction debt and admission control**

A bounded read algorithm is useless if the uncompacted delta is unbounded.

Define four independent limits:

| Limit                     | Protects against                 |
| ------------------------- | -------------------------------- |
| Pending events per entity | Excessive delta processing       |
| Pending bytes per entity  | Large payloads and decoding cost |
| Active ingestion epochs   | Partition fan-out                |
| Pending bytes per shard   | Global compaction instability    |

Provisional starting settings:

```
Soft pending-event limit: 256
Hard pending-event limit: 1,024

Hard pending-byte limit: 64 KiB

Maximum visible ingestion epochs: 4
```

These are experimental parameters.

### **Hot entity sensitivity**

### **Delta backlog exhaustion**

Entity contribution rate

**10,000****/s**

Maximum pending events

2565121,0244,096

Time to exhaust budget if no compaction progress occurs

# **102.4** **ms**

Assumes the backlog starts empty and arrivals occur at the selected sustained rate.

A merchant receiving 10,000 events per second exhausts a 1,024-event limit in approximately 102 ms.

The compactor must therefore be event-driven and prioritize entities by backlog growth, not simply execute a job every few minutes.

For sustained stability:

\[ \mu_{\text{compaction}} > \lambda_{\text{ingestion}} \]

This condition must hold after accounting for write amplification, late-event distribution and resource competition.

When the hard limit is reached, throttle before acknowledgment or perform a bounded synchronous compaction. Never discard acknowledged events or return an incomplete feature result.

Backpressure events count against throughput and availability acceptance criteria. We cannot claim SLA compliance by rejecting difficult requests.

## **25. Compaction scheduling**

Partition the Java maintenance workers logically by shard and entity ownership.

Use a priority derived from:

\[ priority = \max\left( \frac{pendingEvents}{eventBudget}, \frac{pendingBytes}{byteBudget}, \frac{pendingAge}{ageBudget} \right) \]

Scheduling hints may reside in Java memory.

Durable compaction obligations are derived from PostgreSQL's entity heads and sealed ingestion epochs, so restarting a Java worker cannot lose required maintenance.

For hot entities, enforce at most one successful compaction publication at a time. Parallel block construction may still be possible.

Avoid a global task queue or global generation lock shared by all PostgreSQL shards.

## **26. Ingestion epoch retirement**

Add two maintenance tables:

```
CREATE TABLE velocity.ingest_epoch (
    epoch_id      bigint PRIMARY KEY,
    status        smallint NOT NULL,
    created_at    timestamptz NOT NULL,
    sealed_at     timestamptz
);

CREATE TABLE velocity.epoch_coverage (
    epoch_id      bigint NOT NULL,
    bucket_id     integer NOT NULL,
    tenant_id     bigint NOT NULL,
    entity_id     bigint NOT NULL,
    max_seq       bigint NOT NULL,

    PRIMARY KEY (
        epoch_id,
        bucket_id,
        tenant_id,
        entity_id
    )
);
```

OPEN

Accept new contributions

SEALED

No further inserts

COVERED

Every contribution accounted for

RETIRED

Safe to detach and drop

An epoch can retire only when:

\[ \forall e:\ coveredSeq_e \ge maxSeq_{e,epoch} \]

The sealing operation must fence concurrent writers before computing coverage requirements.

A quiet entity with one uncompacted event can otherwise prevent retirement of a large partition. Sealed epochs therefore require a completeness sweep, not just hot-entity-driven compaction.

## **27. Obsolete immutable block reclamation**

```
CREATE TABLE velocity.retired_block (
    cohort_day    date NOT NULL,
    bucket_id     integer NOT NULL,
    tenant_id     bigint NOT NULL,
    entity_id     bigint NOT NULL,
    block_id      bigint NOT NULL,
    retired_at    timestamptz NOT NULL,

    PRIMARY KEY (
        cohort_day,
        bucket_id,
        tenant_id,
        entity_id,
        block_id
    )
);
```

A block becomes retired when no current tile references it.

The reclamation worker deletes retired block rows in bounded batches. Existing database snapshots continue to receive the appropriate MVCC-visible versions.

A retired block identity must never be republished.

This is targeted block-level garbage collection, not deletion of every individual event.

Nevertheless, randomly distributed late arrivals can increase obsolete-block generation significantly. This is one of the principal write-amplification risks.

## **28. Historical retention protocol**

Retention requires both a logical cutoff and physical reclamation.

#### **Physical event-time storage**

A safe initial protocol is:

1. Readers, writers and compactors participate in a shared maintenance fence.
2. The retention coordinator obtains the exclusive fence, draining older operations.
3. Advance the logical cutoff and retention epoch transactionally.
4. Release the fence.
5. Detach and drop fully expired partitions.

New operations must never request expired partitions after the cutoff is advanced.

The expensive partition DDL should not execute while holding the exclusive application fence.

This protocol must be benchmarked for contention and DDL lock interference. More granular reader-epoch fencing should be introduced only if this simpler mechanism fails the SLA.

### **Calendar index expiry**

Calendar summaries may cover days on both sides of the cutoff.

Queries must never consume a complete calendar summary unless its interval is entirely within the requested retained range. Partial ranges are decomposed into smaller tiles or filtered calendar leaf entries.

This preserves logical query exactness.

However, it does not guarantee immediate physical removal of every expired derived statistic. If regulatory requirements demand that, calendar leaves and ancestors must also be purged or rebuilt at expiry.

### **What if a query asks for older data?**

A 365-day retention guarantee does not imply that every historical as-of timestamp can retrieve its own preceding 365 days.

If a requested interval starts before the retained cutoff, return an explicit history-unavailable result. Do not silently substitute a shorter window.

### **Vacuum reality**

Immutable blocks, append-only deltas and partition dropping reduce row-level churn substantially.

They do not eliminate vacuum. PostgreSQL still requires transaction freezing and visibility maintenance, including for insert-only tables. 

postgresql.org



# **Part VI — Performance, scalability and cost**

## **29. p99.9 latency engineering**

The 40 ms target must be measured at the Java velocity-service API boundary, not merely inside PostgreSQL.

## **Proposed end-to-end latency budget**

# **40 ms**

Feature planning and routing

**2** **ms**

Queueing and connection acquisition

**3** **ms**

Parallel PostgreSQL retrieval

**15** **ms**

Decoding and aggregation

**6** **ms**

Feature evaluation and response

**4** **ms**

Tail-latency headroom

**10** **ms**

Engineering budget, not measured performance. Assumes feature retrieval excludes synchronous ingestion and fraud-rule execution.

### **Fan-out affects tail latency**

A request waits for its slowest required shard.

If five independent entity reads must complete, a conservative union-bound allocation gives each branch a failure probability of at most:

\[ \frac{0.001}{5}=0.0002 \]

That corresponds to p99.98 per branch within the allocated database latency budget, even before accounting for shared processing and queueing.

Therefore, targeting PostgreSQL p99.9 alone is insufficient.

### **Database-access requirements**

| Metric                                  | Design target                              |
| --------------------------------------- | ------------------------------------------ |
| Authoritative shard per ordinary entity | 1                                          |
| Retrieval statements per shard          | 1                                          |
| Network exchanges                       | Preferably 1–2                             |
| Unrestricted historical event scans     | 0                                          |
| Partial ordinary event leaves           | At most 2 per continuous intraday interval |
| Delta processing                        | Explicitly bounded                         |
| Historical partitions                   | Only required partial-day cohorts          |
| Unnecessary feature-state decoding      | Minimized                                  |

The number of partial-day accesses increases with the number of distinct feature-window endpoints. It is not bounded by two for an entire request containing arbitrary independent intervals.

## **30. Storage and throughput capacity model**

At the provisional workload:

\[ 10{,}000\times5=50{,}000 \]

entity contributions per second.

That is 4.32 billion contributions per day and 1.5768 trillion contributions over 365 days.

## **Cluster capacity calculator**

Business TPS

**10,000**



Mean entity fan-out

**5**



Encoded logical bytes per contribution

32 B64 B128 B256 B

Retention

30d90d180d365d

Primary shards

8163264

Total data copies, including primary

123

Assumed retained-storage amplification

**1.5****×**



Contributions / second

# **50,000**

Contributions / primary / second

# **3,125**

Retained contributions

# **1.577****T**

Logical payload storage

# **100.92** **TB**

Estimated retained primary data

# **151.37** **TB**

Total replicated storage

# **302.75** **TB**

Estimated retained data per PostgreSQL instance

# **9.46** **TB**

Illustrative decimal-TB model assuming sustained traffic and uniform placement. Amplification is an assumption covering retained data and indexes, not measured. Excludes backups, WAL archives and temporary compaction space. Actual receipt overhead must be included separately when estimating the amplification factor.

### **Why receipts deserve independent optimization**

Assume an idempotency receipt consumes 80 physical bytes per contribution, including its attributable index overhead.

| Receipt retention | Estimated primary storage |
| ----------------- | ------------------------- |
| 1 day             | 345.6 GB                  |
| 7 days            | 2.42 TB                   |
| 30 days           | 10.37 TB                  |
| 365 days          | 126.14 TB                 |

These are illustrative calculations, not measured PostgreSQL row sizes.

At this scale, careless idempotency design can consume more storage than the compressed event projection itself.

Deduplication retention must therefore follow a clearly defined retry and replay contract instead of automatically matching the 365-day feature retention period.

## **31. Read amplification and network cost**

Suppose the average response from PostgreSQL contains 16 KiB of summaries, boundary data and committed deltas.

At 50,000 entity reads per second:

\[ 50{,}000\times16{,}384 =819{,}200{,}000\text{ bytes/s} \]

Approximately 819 MB/s, or 6.55 Gbps, of response payload across the cluster.

### **Cluster read bandwidth by response size**

2 KiB

102.4 MB/s

4 KiB

204.8 MB/s

8 KiB

409.6 MB/s

16 KiB

819.2 MB/s

32 KiB

1,638.4 MB/s

64 KiB

3,276.8 MB/s

50,000 entity reads/s; excludes request traffic, protocol overhead, replication and writes.

The feature compiler must reduce the number of independent aggregate states. The retrieval function must avoid returning unnecessary ancestor summaries and unused state fields.

If Java-side merging transfers too much data, benchmark server-side merging of common fixed-width states as an alternative.

However, do not implement a complex PostgreSQL C extension until SQL retrieval and Java aggregation have been measured.

## **32. Write amplification model**

This design reduces synchronous aggregation writes by deferring historical maintenance.

It does not remove write amplification.

Let:

| Symbol | Meaning                            |
| ------ | ---------------------------------- |
| \(P\)  | Bytes per event projection         |
| \(R\)  | Receipt bytes                      |
| \(I\)  | Foreground index and metadata cost |
| \(L\)  | Bytes of rewritten event blocks    |
| \(A\)  | Bytes of changed aggregate tiles   |
| \(M\)  | Events compacted in one batch      |

An approximate pre-WAL logical write-cost model is:

\[ W_{\text{event}} = P+R+I+\frac{L+A}{M} \]

Physical heap writes, index writes, WAL, full-page images, TOAST and obsolete-block reclamation must then be measured separately.

### **Why batching matters**

Consider a hypothetical 16 KiB leaf block replacement.

| New events merged into that block | Rewritten leaf bytes per new event |
| --------------------------------- | ---------------------------------- |
| 1                                 | 16,384 B                           |
| 16                                | 1,024 B                            |
| 64                                | 256 B                              |
| 256                               | 64 B                               |

For randomly distributed late events, each event may touch a different historical block. That destroys the batching advantage.

If historical late arrivals are sufficiently common, we may need immutable per-tile overlay runs rather than immediate block replacement. Such overlays must have strict run-count and byte limits.

I would treat that as an optimization gate, not include a full LSM implementation in the first version.

## **33. PostgreSQL block and TOAST considerations**

An application block of 16 KiB is not a PostgreSQL page.

The database may store large binary values in TOAST relations, resulting in extra index and heap accesses.

Benchmark these competing layouts:

| Layout                      | Expected advantage                            | Risk                              |
| --------------------------- | --------------------------------------------- | --------------------------------- |
| Ordinary event rows         | Simplicity and efficient selective SQL access | Per-event tuple overhead          |
| 2–4 KiB packed blocks       | Small random-read granularity                 | More block metadata               |
| 8–16 KiB blocks             | Better packing and compression                | TOAST and retrieval amplification |
| Larger column-packed blocks | Better compression                            | Larger boundary reads             |

Measure physical I/O rather than assuming that larger packed blocks are always better.

The best block size may differ for ordinary entities and exceptionally dense gateway entities.

## **34. Horizontal capacity planning**

Under ideal uniform placement:

![Chart](data:image/png;base64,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)

​      

But shard count must be calculated from the limiting resource:

\[ K \ge \max\left( \frac{\lambda_w}{C_w}, \frac{\lambda_r}{C_r}, \frac{Storage}{C_s}, \frac{Bandwidth}{C_b} \right) \]

Where each \(C\) represents measured sustainable capacity under the required tail-latency SLA and concurrent maintenance.

Add failure headroom and skew constraints.

Do not use benchmark maximum TPS as production sustainable capacity.

### **Virtual buckets and gateway isolation**

Move hot buckets away from ordinary entities. This isolates interference but does not eliminate single-entity serialization.

For an entity receiving 10,000 contributions/s, batching 64 contributions reduces the required per-entity commit rate to approximately:

\[ \frac{10{,}000}{64}=156.25 \]

serialized commit batches per second.

But filling a batch of 64 at that arrival rate takes approximately 6.4 ms.

That batching delay consumes part of the write-path SLA.

If batching and dedicated placement cannot handle a gateway entity, multiple logical lanes become a possible alternative. They introduce snapshot coordination and read fan-out, and therefore should not be the default design.

# **Part VII — Consistency, recovery and evolution**

## **35. Formal correctness invariants**

For an entity at database snapshot \(s\):

- \(L_s\): `last_seq`.
- \(C_s\): `covered_seq`.
- \(H_s\): published historical representation.
- \(D_s\): uncompacted committed delta representation.

Subject to retention, the logical event set is:

\[ E_s=H_s\uplus D_s \]

with:

\[ H_s=\{e:seq(e)\le C_s\} \]

\[ D_s=\{e:C_s<seq(e)\le L_s\} \]

The historical representation and delta must not overlap in sequence coverage.

For a supported aggregate and interval \(W\):

\[ A(E_s,W)=A(H_s,W)\oplus A(D_s,W) \]

The operator \(\oplus\) merges aggregate states.

This equation is valid for the supported aggregate algebra and append-only contributions. Arbitrary corrections require additional rules.

### **Publication invariant**

Compaction replaces a contiguous delta prefix with a logically equivalent historical representation:

\[ A(H_{\text{old}}\uplus D_{\text{old}},W) = A(H_{\text{new}}\uplus D_{\text{new}},W) \]

For every supported interval \(W\), assuming no concurrent logical changes are included in the comparison.

PostgreSQL's atomic transaction publication is the mechanism that exposes either the old or new representation, never a partially published mixture.

## **36. Recovery and high availability**

Use primary reads for freshness.

For acknowledged-write durability against primary-node failure, configure synchronous PostgreSQL replication appropriate to the failure model.

`remote_apply` additionally waits for replay on the synchronous standby, while synchronous WAL durability can be sufficient when all feature reads remain on the primary and failover waits for recovery. 

postgresql.org



Neither setting, by itself, guarantees safe promotion or prevents split-brain.

| Failure                              | Required behavior                                            |
| ------------------------------------ | ------------------------------------------------------------ |
| Java process crashes before commit   | PostgreSQL rolls back                                        |
| Java crashes after commit            | Retry returns existing receipt                               |
| Compactor crashes before publication | Existing representation remains authoritative                |
| Compaction transaction aborts        | No partial generation visible                                |
| Primary restarts                     | Recover through native WAL                                   |
| Primary permanently lost             | Promote a qualified standby after fencing                    |
| Standby unavailable                  | Block or explicitly reject writes if durability policy cannot be met |
| Stale shard routing                  | Reject incorrect ownership epoch                             |
| Retention interrupted                | Resume idempotent lifecycle transitions                      |

We must choose consistency and durability over silently degraded stale reads.

## **37. Bucket migration**

Migration is an ownership transfer, not an ordinary dual-write operation.

The initial implementation should support a conservative migration:

```
ACTIVE on source
    ↓
Prepare target
    ↓
Copy bucket data and validate
    ↓
DRAIN source
    ↓
Fence source writes and reads
    ↓
Transfer final changes
    ↓
Activate target at new ownership epoch
    ↓
Update routing map
    ↓
Reclaim source copy
```

The final transfer must preserve entity heads, receipt identities, published tiles, historical blocks and uncovered deltas.

An offline drain-and-copy version is simpler to verify but can cause temporary bucket unavailability.

A later online migration mechanism can use a consistent initial copy plus ordered change capture and a brief fenced cutover.

Do not claim uninterrupted 40 ms service during migration until the migration protocol has been implemented and tested.

## **38. Historical corrections**

Late-arriving insertions are straightforward: append the contribution and merge it immediately during reads.

Corrections and retractions are harder.

Suppose the historical maximum is 10,000 and the event carrying that value is retracted. Subtracting its contribution does not reveal the next maximum.

| Aggregate        | Retraction strategy                                        |
| ---------------- | ---------------------------------------------------------- |
| COUNT            | Signed count contribution                                  |
| SUM              | Subtract old value, add replacement                        |
| AVG              | Adjust sum and count                                       |
| MIN/MAX          | Recompute affected summaries or maintain specialized state |
| Exact distinct   | Maintain multiplicities or specialized index               |
| Exact percentile | Maintain distribution/order-statistic information          |

For the initial implementation, support ordinary insertions and late insertions in the asynchronous delta path.

For general corrections, use a synchronous repair-and-publication transaction:

```
Resolve original event identity
→ Validate correction
→ Rebuild affected event blocks and summaries
→ Update old and new temporal locations
→ Publish atomically
→ Acknowledge correction
```

This requires a durable event locator and an explicit correction identity/version protocol, neither of which is included in the initial DDL.

Until implemented, reject unsupported correction operations rather than accepting them and returning incorrect features.

The 40 ms retrieval SLA also does not establish a 40 ms correction-write SLA.

## **39. Feature-definition evolution**

Every aggregate-state schema has a version.

```
Version 1
  COUNT
  SUM(amount)
  MAX(amount)

Version 2
  COUNT
  SUM(amount)
  MAX(amount)
  SUM(amount WHERE channel = ATM)
```

A version change requires historical reconstruction if the new sufficient statistic cannot be derived from existing summaries.

Use a backfill protocol:

```
Build new state from a consistent event snapshot
→ Record source generation and coverage
→ Apply intervening committed contributions
→ Verify against reference aggregation
→ Atomically activate new state version
→ Retire previous index generation
```

Never mix aggregate vectors from incompatible schemas.

The immutable event projection must contain enough underlying information to reconstruct the new state. Otherwise, the feature must declare a later start of valid history or undergo a separate historical data import.

# **Part VIII — Java implementation**

## **40. Repository structure**

```
velocity-engine/
│
├── velocity-api/
│   ├── FeatureQuery
│   ├── ContributionBatch
│   └── ConsistencyMode
│
├── velocity-algebra/
│   ├── AggregateAlgebra
│   ├── AggregateVector
│   ├── NumericSemantics
│   └── PredicateEvaluator
│
├── velocity-planner/
│   ├── FeatureCompiler
│   ├── IntervalDecomposer
│   ├── DyadicCover
│   └── SharedQueryPlanner
│
├── velocity-storage/
│   ├── TemporalTileKey
│   ├── AdaptiveTileBuilder
│   ├── CalendarIndex
│   ├── EventBlock
│   └── BlockCodec
│
├── velocity-postgres/
│   ├── EntityRepository
│   ├── TileRepository
│   ├── BlockRepository
│   ├── DeltaRepository
│   ├── ReceiptRepository
│   └── TransactionExecutor
│
├── velocity-routing/
│   ├── BucketRouter
│   ├── OwnershipValidator
│   └── ShardConnectionManager
│
├── velocity-maintenance/
│   ├── CompactionScheduler
│   ├── CompactionBuilder
│   ├── PublicationTransaction
│   ├── EpochRetirement
│   └── RetentionCoordinator
│
└── velocity-verification/
    ├── ReferenceOracle
    ├── PropertyTests
    ├── FaultInjection
    ├── JmhBenchmarks
    └── LoadGenerator
```

## **41. Runtime implementation choices**

| Component             | Proposed implementation           |
| --------------------- | --------------------------------- |
| Request orchestration | Java                              |
| PostgreSQL access     | PostgreSQL JDBC                   |
| Connection pooling    | HikariCP or equivalent            |
| Serialization         | Versioned packed binary           |
| Feature execution     | Primitive-array aggregate vectors |
| Durable state         | Standard PostgreSQL               |
| Transport             | Kafka where appropriate           |
| Immutable block cache | Optional bounded Caffeine cache   |
| Metrics               | Micrometer / Prometheus           |
| Property testing      | jqwik                             |
| Microbenchmarks       | JMH                               |
| JVM profiling         | async-profiler / JFR              |
| Integration tests     | Real PostgreSQL instances         |

Caching is an optimization, not a correctness dependency.

An immutable block can be cached by its complete identity and format version. A cached mutable tile directory cannot be treated as authoritative without validating its current version.

I would avoid caching mutable entity state initially. PostgreSQL's buffer cache already provides a substantial cache layer, and an additional coherence protocol increases complexity.

# **Part IX — Verification before production**

## **42. Competing prototypes**

The proposed design must compete against simpler alternatives.

| Prototype | Mechanism                                                    |
| --------- | ------------------------------------------------------------ |
| A         | Entity-first PostgreSQL event rows                           |
| B         | PostgreSQL fixed hierarchical tiles with raw boundary events |
| C         | Packed immutable blocks with calendar summaries              |
| D         | Direct-address adaptive temporal tiles with bounded deltas   |

All four must use equivalent feature semantics, durability, hardware and workload.

Prototype D only deserves production investment if it demonstrates an actual advantage over B and C.

## **43. Correctness testing**

The brute-force oracle should retain events and calculate feature values directly.

```
Aggregate expected =
    oracle.aggregate(entity, from, to);

Aggregate actual =
    velocityEngine.aggregate(entity, from, to);

assertEquals(expected, actual);
```

Generate randomized combinations of event arrivals, duplicate deliveries, compaction operations, retention advances and concurrent queries.

Validate the committed snapshot represented by each query rather than comparing against an independently changing oracle state.

## **44. Benchmark matrix**

| Scenario                       | Purpose                                  |
| ------------------------------ | ---------------------------------------- |
| Uniform entity distribution    | Establish baseline scaling               |
| Zipfian distribution           | Test realistic skew                      |
| Single gateway entity          | Expose serialization ceiling             |
| Sparse entities                | Quantify metadata overhead               |
| Dense historical entities      | Test long-window acceleration            |
| Identical timestamps           | Verify timestamp atom behavior           |
| Non-aligned endpoints          | Verify exact boundary reconstruction     |
| Late events across 365 days    | Stress write amplification               |
| Concurrent compaction          | Measure foreground interference          |
| Cold cache                     | Measure storage latency                  |
| Partition retirement           | Measure DDL and maintenance interference |
| Primary failover               | Validate acknowledged-write recovery     |
| Burst above sustained capacity | Validate backpressure                    |

Populate realistic historical data before measuring long-window queries. Testing an empty or one-day-old database cannot validate a 365-day architecture.

Use open-loop load generation to avoid coordinated omission, where a saturated service appears fast because the benchmark stops issuing requests while waiting.

## **45. Production acceptance gates**

### **Architecture validation checklist**

Unverified

**Correctness**

Zero discrepancies against the exact reference oracle.

**Freshness**

Every successful post-commit read includes the acknowledged contribution.

**Throughput**

Sustain 10,000 business TPS and the associated measured entity workload.

**Tail latency**

End-to-end feature retrieval p99.9 ≤ 40 ms.

**Maintenance**

Stable compaction debt with retention and vacuum active.

**Efficiency**

Measured read/write amplification and storage cost improve on simpler prototypes.

**Skew tolerance**

Meet the agreed gateway-entity workload envelope.

**Recovery**

Preserve acknowledged writes under the specified failure model.

**Availability**

Count timeouts, rejected requests and backpressure against the service SLO.

Run sustained mixed-workload experiments, including a proposed 72-hour soak test, and capture latency distributions during compaction, checkpointing, partition retirement and recovery.

Publish raw results, hardware details, PostgreSQL configuration, event distribution and feature definitions.

# **Part X — Architectural decision**

## **46. Assessment against the six pillars**

| Pillar                 | Expected advantage                                   | Principal unresolved risk                        |
| ---------------------- | ---------------------------------------------------- | ------------------------------------------------ |
| Operational complexity | One authoritative database technology                | Custom tile and compaction implementation        |
| Cost                   | Packed event projections and shared aggregate states | Receipts, WAL, replication and temporary space   |
| Performance            | Batched direct-address retrieval                     | Random I/O, PostgreSQL planning and tail latency |
| Efficiency             | Density-adaptive indexing                            | Summary and block rewrite amplification          |
| Maintenance            | Physical partition retirement                        | Metadata vacuum, obsolete-block reclamation      |
| Scalability            | Independent entity-local shards                      | Single gateway-entity serialization              |

## **47. Implementation roadmap**

01

**Establish the performance baseline**

Exact SQL aggregation, realistic workload generator, event projection sizing and PostgreSQL shard capacity.

Gate: Measured baseline.

02

**Implement the mathematical core**

Aggregate algebra, binary codec, interval cover and adaptive temporal tiles independently of PostgreSQL.

Gate: Differential correctness tests pass.

03

**Implement PostgreSQL temporal storage**

Entity heads, immutable blocks, tile directories, committed deltas and batched retrieval.

Gate: Exact reads with immediate visibility.

04

**Implement maintenance mechanisms**

Atomic publication, compaction scheduling, retention fencing and block reclamation.

Gate: Stable storage and compaction debt.

05

**Validate horizontal scaling**

Multiple PostgreSQL primaries, routing, skew isolation, failover and migration.

Gate: 10,000 TPS and p99.9 ≤ 40 ms demonstrated.

## **48. Final recommended architecture**

## **PostgreSQL Adaptive Temporal Aggregate Engine**

Proposed working name: PATA

The design's primary innovation is the combination of **direct-address temporal aggregation, density-adaptive immutable blocks and transactionally consistent delta coverage**.

It draws on the aggregate-aware temporal-storage principle demonstrated by BTrDB, but adapts the mechanism to PostgreSQL's relational and transactional environment rather than attempting to reproduce BTrDB's storage engine. 

usenix.org



### **What remains unresolved**

I would not authorize a full production implementation before resolving these five issues:

1. Whether direct-address tile retrieval is genuinely faster than simpler fixed hierarchical tiling inside PostgreSQL.
2. Whether the per-entity metadata lock can sustain the required gateway workload.
3. Whether the actual distribution of feature windows and predicates keeps aggregate-state size and candidate tile counts sufficiently small.
4. Whether compaction remains economical under historical late-arrival workloads.
5. Whether synchronous persistence, multi-entity atomicity and historical corrections must be included in the same 40 ms service contract.

I have made explicit design choices to permit small mutable metadata tables, use adaptive binary temporal tiles, separate calendar and intraday indexing, and initially restrict the fast path to registered mergeable aggregate states. These are proposed decisions, not established requirements.

**My final recommendation is to prototype this architecture using standard PostgreSQL and Java before investing in a custom PostgreSQL extension or a full LSM implementation.**

The storage algorithms are technically defensible as candidates, but the schemas and pseudocode have not been executed, formally verified or benchmarked. The p99.9 40 ms target remains an acceptance criterion—not a demonstrated capability.