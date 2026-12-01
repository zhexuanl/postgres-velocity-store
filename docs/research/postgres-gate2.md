# Gate 2 — PostgreSQL access paths and visibility

PostgreSQL 14.24 on Ubuntu 22.04 WSL2, client Python 3.13 with Psycopg 3.2.13. Private loopback cluster, 64 MiB shared buffers, JIT and parallel gather disabled, autovacuum disabled for the isolated run. Fixture loaded and vacuum-analyzed before measurement. Durability defaults applied. Data fit in cache. The run used one dense key with 24,000 events across 240 minutes, one sparse key with 130 events spaced 11 minutes apart, and 96 additional scoped keys. The query was a nonaligned four-hour interval. It used one nullable amount and one predicate scope to isolate the access path.

The event control returned raw projections through an entity-first primary key. The tile variant requested 238 complete minute IDs with `= ANY(bigint[])`. The pack variant requested four 64-minute blocks with a composite key range and decoded fixed 48-byte state entries for occupied minutes. Packs were capped at 3,072 bytes and used `STORAGE EXTERNAL` to expose out-of-line TOAST without compression changing the comparison. Both summary variants separately read exact raw events at the two edges. The script reconciles row count, non-null count, exact sum, extrema and thus rational average before reporting. Fixture sums fit in the experiment's fixed 64-bit encoding. The Java contract permits wider sums.

## Access paths

Index and buffer counters below are per-layout differences in `pg_stat_user_indexes` and `pg_statio_user_tables` during the ordinary binary fetch. The script subsequently gathers a full `EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF, FORMAT JSON)` for each statement. Planning and execution times are sums of those server plan timings in milliseconds. Binary DataRow bytes include field lengths, payloads and DataRow framing, with command metadata and TCP bytes outside the count. [PostgreSQL 14 EXPLAIN](https://www.postgresql.org/docs/14/sql-explain.html) · [PostgreSQL 14 statistics view semantics](https://www.postgresql.org/docs/14/monitoring-stats.html)

| Key | Layout | Raw events returned | Candidate keys → summary rows | DataRow bytes | Index scans / entries / direct heap fetches | Heap / index / TOAST heap / TOAST index hits | Planning / execution ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Dense | Events | 23,996 | — | 1,017,060 | 0 / 0 / 0 | 302 / 1 / 0 / 0 | 0.188 / 4.910 |
| Dense | Tiles + edges | 196 | 238 → 238 | 27,110 | 3 / 436 / 196 | 119 / 12 / 0 / 0 | 0.503 / 0.373 |
| Dense | Packs + edges | 196 | 4 → 4 | 19,872 | 2 / 196 / 196 | 6 / 9 / 4 / 5 | 0.236 / 0.095 |
| Sparse | Events | 21 | — | 879 | 1 / 21 / 21 | 1 / 4 / 0 / 0 | 0.036 / 0.017 |
| Sparse | Tiles + edges | 0 | 238 → 21 | 1,611 | 3 / 130 / 0 | 90 / 10 / 0 / 0 | 0.306 / 0.138 |
| Sparse | Packs + edges | 0 | 4 → 4 | 1,196 | 3 / 4 / 0 | 1 / 9 / 0 / 0 | 0.155 / 0.040 |

Dense event read and dense pack lookup used sequential scans. The pack table was three main heap pages. Both tile queries used the key prefix in a bitmap index scan, then filtered minute IDs in the heap. The sparse tile scan read 130 index entries to return 21 summaries despite receiving all candidate IDs in one statement. The packs decoded 240 summaries and kept 238 on the dense key, and decoded 24 and kept 21 on the sparse key. The index view excludes bitmap heap tuple fetches from its direct heap-fetch counter. Heap hit counts and the bitmap plan show the work that counter omits. The ordinary fetches had zero buffer reads in this sample.

## Footprint and late-write WAL

| Relation | Rows | Main heap bytes | Main index bytes | TOAST heap + index + forks | Total relation bytes | Mean whole-row datum bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Events | 36,418 | 2,473,984 | 2,236,416 | 0 | 4,743,168 | 63.59 |
| Tiles | 12,658 | 1,179,648 | 729,088 | 0 | 1,941,504 | 87.99 |
| Packs | 219 | 24,576 | 16,384 | 851,968 | 925,696 | 2,826.34 |

Whole-row datum size represents logical row serialization and includes external payload data. Use physical page sizes to assess on-disk footprint. Summary variants still need equivalent exact event projections to serve their edges, so the fixture charges summary relations in addition to events.

| Operation | WAL records | Full-page images | Statement WAL bytes |
| --- | ---: | ---: | ---: |
| Append 100 raw events to an existing historical minute | 201 | 4 | 49,574 |
| Update that minute's tile | 3 | 3 | 19,553 |
| Replace its 3,072-byte pack | 9 | 6 | 44,636 |

Each measured statement ran in a rollback transaction after `CHECKPOINT`. The replacement payload was built before the measured pack update. Values exclude commit, summary assembly, receipt, head, replica and maintenance work. This is a first-touch checkpoint sample with full-page images. A steady mixed-load WAL rate needs a separate run.

## Atomic publication schedule

Four independent connections executed below in script order. The writer and compactor held open transactions while readers ran. Each read resolved the covered prefix, base generation and current delta in one SELECT.

| Observation | Covered sequence | Row count | Sum |
| --- | ---: | ---: | ---: |
| Pinned reader while sequence 3 uncommitted | 1 | 2 | 40 |
| Fresh reader after sequence 3 commit | 1 | 3 | 53 |
| Pinned reader after sequence 3 commit | 1 | 2 | 40 |
| New pinned reader just before publication | 1 | 3 | 53 |
| Fresh reader while new base, head and cleanup uncommitted | 1 | 3 | 53 |
| Fresh reader after sequence 4 commits during publication | 1 | 4 | 82 |
| Pinned reader after publication commits | 1 | 3 | 53 |
| Fresh reader after publication commits | 3 | 4 | 82 |

Sequences 3 and 4 arrived with event times earlier than sequence 2. The compactor included only sequences through 3, then atomically replaced the base and head and deleted the covered delta. Sequence 4 stayed visible through the delta. This schedule checks snapshot visibility for one entity and a known committed prefix. Commit-order allocation, ownership fencing, receipt handling and crash/failover need their own experiments. PostgreSQL's per-statement and first-statement transaction snapshots explain the fresh and pinned results. [PostgreSQL 14 transaction isolation](https://www.postgresql.org/docs/14/transaction-iso.html)

A split-snapshot control read base total 19 before publication and delta total 29 after publication. The mixed result was 48 while the consistent result was 82. A fresh-database rerun repeated the non-timing access counters, storage sizes and WAL byte counts above and verified this control.

## Reproduce

Use a fresh disposable PostgreSQL cluster or database. The script creates `velocity_gate2` and needs privilege to issue `CHECKPOINT`. It refuses to overwrite an existing schema. Start and stop your own cluster with `pg_ctl`, or point the probe at an already isolated instance.

```sh
python -m pip install 'psycopg[binary]==3.2.13'
createdb -h 127.0.0.1 -p 55423 velocity_gate2_test
python scripts/pg_gate2.py --dsn 'host=127.0.0.1 port=55423 dbname=velocity_gate2_test sslmode=disable' > gate2-postgres.json
```

Keep indexed events as the sparse control. Warm dense reads justify further summary work. Select a pack format only after measuring out-of-line accesses and late-rewrite overhead at realistic relation sizes. This run used two synthetic reads at one scale and version. It establishes neither a crossover threshold nor the 10,000-decision TPS or p99.9 target.
