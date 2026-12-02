# Source evidence

Local source groundings use `D:/References`. Upstream papers establish their own mechanisms and reported workloads. Only the Java slice has executed correctness results in this workspace.

## Temporal aggregation

| Reference and revision | Verified mechanism and transfer limit |
| --- | --- |
| Chronon/Zipline snapshot under `chronon-zipline/chronon-main` | `online/src/main/scala/ai/chronon/online/TileCodec.scala` builds the unwindowed row aggregator, serializes normalized IR and expands it to windowed layouts. `aggregator/src/main/scala/ai/chronon/aggregator/windowing/HopsAggregator.scala` builds timestamp-keyed sparse maps per resolution and emits sorted arrays. These support window-independent stored state, while state deduplication across aggregate types needs a separate compiler. Related source test `TileCodecTest.scala`. |
| Same Chronon snapshot | `SawtoothMutationAggregator.scala` under the same windowing package rounds the lower bound in `updateIr`. `SawtoothOnlineAggregator.scala` combines collapsed history, tail hops and streaming inputs. Window-specific collapse at a batch reference point cannot answer any later arbitrary interval. `TwoStackLiteAggregationBuffer.pop` can rebuild the front stack, so aggregate work is amortized. Related tests `SawtoothOnlineAggregatorTest.scala` and `TwoStackLiteAggregatorTest.scala`. |
| Same Chronon snapshot | `flink/src/main/scala/ai/chronon/flink/window/Trigger.scala` has a buffered trigger that returns `FIRE` without purging. `FlinkRowAggregators.scala` emits the current accumulator IR and derives `isComplete` from the watermark. Related test `TriggerTest.scala`. If successive emissions for a tile contain counts 1 and 2, treating both as disjoint deltas gives 3. Replacement or provably disjoint coverage is required. Completion alone does not establish PostgreSQL commit coverage. |
| IBM sliding-window-aggregators `54c793b1785c1407c0a93dccbbabc486d962690f` | `cpp/src/DABALite.hpp` is a FIFO aggregate queue for ordered insert and eviction. The paper proves a worst-case constant number of aggregate operations per queue operation. `cpp/src/FiBA.hpp` combines values at equal timestamps and exposes an inclusive `rangeQuery`. Its paper gives amortized update cost `O(log d)` with boundary distance `d`. Compare FiBA only when an online dynamic tree is justified and adapt its range and identity semantics explicitly. Neither provides PostgreSQL durability or retention. [DABA Lite](https://research.ibm.com/publications/in-order-sliding-window-aggregation-in-worst-case-constant-time) · [FiBA](https://research.ibm.com/publications/optimal-and-general-out-of-order-sliding-window-aggregation) |
| BTrDB `018879fbbb8a629188a309cad96f5f5fc6a1a97a` | `qtree/qtree.go` implements statistical and arbitrary-width window evaluation through a time-partitioned tree. `StatRecord` carries floating-point extrema and mean plus a count. Use the summary-versus-descent idea. PostgreSQL row access, exact minor-unit arithmetic and shard authority have different constraints. [FAST paper](https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen) |
| OpenMLDB `82dc6d894086f4c3699b6b6dca4a0cf4fb8d1fd7` | `hybridse/src/vm/runner.cc` in `RequestAggUnionRunner::RequestUnionWindow` combines base rows and long-window preaggregates and explicitly handles the request row. `transform_request_mode_test.cc` exercises long-window plan generation and `src/storage/aggregator_test.cc` has out-of-order cases. Original Chinese deployment docs at `docs/zh/openmldb_sql/deployment_manage/DEPLOY_STATEMENT.md` limit conditional long windows to memory tables, time-based buckets and restricted predicates. This grounds the fixed-bucket comparator and the need for an explicit current-row rule. [Authors' SIGMOD paper](https://dbgroup.cs.tsinghua.edu.cn/ligl/SIGMOD25-OpenMLDB.pdf) · [Chinese source documentation](https://github.com/4paradigm/OpenMLDB/blob/82dc6d894086f4c3699b6b6dca4a0cf4fb8d1fd7/docs/zh/openmldb_sql/deployment_manage/DEPLOY_STATEMENT.md) |

The local Chronon archive has no Git metadata. Git blob fingerprints for the exact inspected bytes follow.

| File | Blob fingerprint |
| --- | --- |
| `TileCodec.scala` | `3e24ca3255bbf13536c5141b96b6eb66edb97f81` |
| `HopsAggregator.scala` | `f319d8a18686e7e9d99bba60215795ec6a30d943` |
| `SawtoothMutationAggregator.scala` | `127af68d313576a417d5a8c736fa8476df71c9de` |
| `TwoStackLiteAggregationBuffer.scala` | `a9ad3f2bc4a2645c30094bb116cf3754a7758126` |
| `Trigger.scala` | `663a07a7f0e83f3bee4fe20578ce5b7c5f25c7fd` |
| `FlinkRowAggregators.scala` | `d4dddc18a17bb18e13c9ac27c4a11140f922f683` |

Chronon, IBM's implementation and OpenMLDB carry Apache 2.0 licenses. BTrDB carries an MIT-style license. Reference code remains external. A future distribution that incorporates source must review the relevant notices and redistribution terms.

## PostgreSQL mechanisms

Source revision `9647bb9ba3df10eed444558195a4bcf4289baca5` under `D:/References/postgres`. Results below describe inspected code and documentation. The physical feasibility plan requires a running instance of the deployment version.

| Source path and symbol | Consequence |
| --- | --- |
| `src/backend/utils/time/snapmgr.c`, `GetTransactionSnapshot` | Transaction-snapshot isolation pins and reuses a snapshot. At READ COMMITTED, take a fresh data statement after a fence if prior statements waited, then resolve authority, base and delta in that data statement. Verify the chosen transaction protocol with a deterministic schedule. [Isolation documentation](https://www.postgresql.org/docs/18/transaction-iso.html) |
| `src/backend/executor/nodeLockRows.c`, `ExecLockRows` | Tuple locking has distinct outcomes after concurrent updates, including serialization failure under transaction-snapshot isolation. A per-entity head needs a declared retry contract and measured serialized lock tenure. |
| `src/backend/commands/indexcmds.c`, `DefineIndex` | A partitioned table's unique constraint must include the partitioning key. A receipt indexed by cohort and ID cannot reject a replay across cohorts unless the cohort is stable by construction. [Partitioning documentation](https://www.postgresql.org/docs/18/ddl-partitioning.html) |

KurrentDB, RocksDB, Badger, QuestDB, Akumuli and TigerBeetle are deferred comparison inputs. The current candidate requires neither another storage engine nor a PostgreSQL extension. Revisit an external mechanism only for a named bottleneck demonstrated by a physical prototype.

## Durable slice settlement

Inventory confirmed read-only local trees for `chronon-zipline/chronon-main`, `postgres`, `pgjdbc`, `sliding-window-aggregators`, `btrdb-server`, `Akumuli`, `KurrentDB`, `rocksdb`, `OpenMLDB`, `questdb`, `tigerbeetle` and `badger`. The existing evidence above determines which concrete mechanisms matter now. TigerStyle's explicit bounds and deterministic failure checks apply to this Java/SQL slice. Its language-specific conventions do not define the Java API. [Local TigerStyle reference](../docs/TIGERSTYLE.md)

- PostgreSQL `src/backend/commands/sequence.c:nextval_internal` allocates independently of transaction completion. Committing a larger allocation first and compacting through it would lose a later-committing smaller allocation. Serialize the sequence through an entity's head row. `src/backend/access/transam/xact.c` governs local WAL flush on synchronous commit. Keep PostgreSQL's transaction and recovery implementation. [Transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)
- `src/backend/access/heap/heapam_visibility.c:HeapTupleSatisfiesVacuum` and `src/backend/storage/ipc/procarray.c:GetOldestNonRemovableTransactionId` protect old row versions while snapshots need them. `src/backend/commands/tablecmds.c:ATExecDetachPartition` and `DetachPartitionFinalize` coordinate separate DDL lifecycle steps. Atomic row replacement and a covered prefix can share one transaction now. Physical partition retirement needs its own reader-fence experiment.
- Chronon `SawtoothOnlineAggregator.scala:lambdaAggregateIr`, blob `8965151ef18e3b4261c8e4fdf07c0652f644c074`, combines historical and streaming state at a time-based cutoff. Its aggregate IR is useful prior art. This engine retains the existing Java band and aggregate implementation and uses PostgreSQL commit coverage, which admits an earlier event timestamp after a newer one has been published. No external source is vendored into this slice. Chronon is Apache 2.0; PostgreSQL and pgJDBC remain external infrastructure and dependency.

## Authoring and serving reference

The local Chronon snapshot exposes a Python authoring façade for projections, aggregations, windows and joins. Its compiler emits Thrift-schema JSON. The checked serving path uses Vert.x HTTP and a Java wrapper around the Scala fetcher. The portable concepts are typed source projections, keyed groups and named fetches over registered definitions. Velocity Store's Java service will use native Protocol Buffers messages and generated gRPC bindings. [Authored definition ADR](../adr/0002-user-authored-definitions.md)

| Under `D:/References/chronon-zipline/chronon-main` | Git blob fingerprint |
| --- | --- |
| `python/src/ai/chronon/types.py` | `b6fb324831cf4697a5c66e2d0cb7cb548ec95270` |
| `python/src/ai/chronon/cli/compile/compiler.py` | `e342a04783846581fc65138bc4e5defb50a8b841` |
| `service/src/main/java/ai/chronon/service/FetcherVerticle.java` | `95f967b123806a0f0c22b8e69ceebbc61fc1c05b` |
| `online/src/main/java/ai/chronon/online/JavaFetcher.java` | `69b912d3330e10588d9cda95bbc270154ec054a9` |
