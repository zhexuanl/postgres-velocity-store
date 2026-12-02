# PostgreSQL tile ranges and byte-bounded packs

Keep sparse one-minute rows and composite-prefix time ranges as the V001 physical control. A byte-bounded pack merits a dense-history follow-up. Its narrow-window overfetch and insertion behavior need to be measured before choosing it for durable writes.

## Exact read comparison

The probe reused the Gate 2 fixture on PostgreSQL 14.24 under WSL2. The dense key has 24,000 events in 240 occupied minutes. The sparse key has 130 events spaced 11 minutes apart. The 96 other keys supply background rows. Each measured query uses one entity and one aggregate scope. The four-hour and five-minute windows have unaligned bounds. Summary paths use exact raw events at both ends and summary states from fully enclosed minutes. [Gate 2 fixture](postgres-gate2.md)

Fixed rows store one state per occupied minute. Two queries read those same rows, one enumerating candidate minute IDs with `ANY` and one binding lower and upper time bounds. Adaptive packs group consecutive **occupied** minutes, capped at 1,536 encoded bytes or 32 48-byte states. A full dense pack covers 32 consecutive minute slots. A full sparse pack spans 342 slots, from its first occupied minute through its last. The read checks at most one predecessor by pack start and scans starts in the requested interval. The client decodes selected packs and keeps only fully enclosed minutes.

Each result matched the raw event fold for row count, non-null count, exact sum, min and max. Those states also determine exact rational average. Two additional sparse checks covered an all-null minute and a gap between packs ending at the timestamp of an excluded event. In the gap the index found a predecessor and the pack overlap check discarded it before any payload reached the client.

All reads shown were warm. Each cell gives binary PostgreSQL DataRow bytes followed by shared buffer hits from the server plans. Edge reads are included. DataRow bytes exclude parameters, command metadata and TCP framing. The server plan hits include repeated page accesses.

| Key and window | Raw events | Tile with `ANY` | Tile with range | Adaptive pack |
| --- | ---: | ---: | ---: | ---: |
| Dense, four hours | 1,017,060 / 302 | 27,110 / 129 | 27,110 / 128 | 19,916 / 17 |
| Dense, five minutes | 21,188 / 12 | 8,709 / 20 | 8,709 / 16 | 10,019 / 16 |
| Sparse, four hours | 879 / 4 | 1,611 / 98 | 1,611 / 28 | 1,547 / 11 |
| Sparse, five minutes | 43 / 4 | 79 / 13 | 79 / 9 | 1,547 / 11 |

In the wide sparse `ANY` plan, the bitmap index condition matched the full entity prefix and the heap filtered out 109 of its 130 tile rows. The range plan put both time bounds into the index condition and returned the same 21 tile rows. In narrow windows both forms included the minute constraint in the index condition. The dense wide pack read used eight rows and kept 238 of 240 decoded states. The sparse narrow pack used one row and kept one of 32 decoded states. Raw events used the fewest shared buffer hits and response bytes in both sparse windows.

## Footprint and late rewrite

| Layout | Rows | Main heap bytes | Main index bytes | TOAST heap bytes | Total relation bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed tile rows | 12,658 | 1,179,648 | 729,088 | 0 | 1,941,504 |
| Adaptive packs | 397 | 655,360 | 32,768 | 0 | 729,088 |

Both alternatives require the same raw event relation. The pack table used `STORAGE EXTERNAL` and its TOAST index occupied 8,192 bytes with an empty TOAST heap. This sample kept every pack inline.

Changing one already occupied historical minute wrote 19,553 WAL bytes for the row tile and 20,405 for the replacement 1,536-byte payload. Both statements produced three WAL records and three full-page images immediately after separate checkpoints. The update measurements were rolled back and cover the summary statement only. A fresh-database repeat reproduced the footprint, WAL and read counts.

The experiment assigns initial boundaries by occupied-minute ordinal. An insertion into an earlier unoccupied minute followed by rebuilding on this ordinal can move every later pack boundary. Before a durable pack implementation, test local insertion and split rules with mixed rates, measure writes and decode work on actual V001 keys and exact numeric sums, and verify the publication transaction. These are single-key SQL results with a 64-bit fixture encoding. V001 uses exact `numeric` sums and a batched range join across currencies, bands, and the overlay. The test has no cold-cache, concurrency, or tail latency measurements.

## Reproduce

Use a fresh disposable PostgreSQL database in a cluster where the probe can issue checkpoints. The script inherits Gate 2's fixture schema and refuses to overwrite it. It emits JSON with native plans and metrics.

```sh
python -m pip install 'psycopg[binary]==3.2.13'
createdb -h 127.0.0.1 -p 55423 -U velocity velocity_layout
python -B scripts/pg_layout_settlement.py --dsn 'host=127.0.0.1 port=55423 dbname=velocity_layout user=velocity sslmode=disable' > velocity-layout.json
```
