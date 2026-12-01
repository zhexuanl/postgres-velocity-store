"""Compare three PostgreSQL access paths and exercise atomic snapshot publication."""

import argparse
from contextlib import ExitStack
import json
from struct import Struct
from time import monotonic, sleep

import psycopg


MINUTE = 60_000_000
PACK_WIDTH = 64
PACK_ENTRY = Struct("!6q")
SCOPE = "tenant=1 AND kind=1 AND entity=%s"
EVENTS = f"SELECT id,t,amount FROM events WHERE {SCOPE} AND t >= %s AND t < %s"
TILES = f"SELECT minute,n,nn,total,lo,hi FROM tiles WHERE {SCOPE} AND minute=ANY(%s::bigint[])"
PACKS = f"SELECT payload FROM packs WHERE {SCOPE} AND block BETWEEN %s AND %s"
PACK_PAYLOAD = """string_agg(int8send(minute) || int8send(n) || int8send(nn) ||
    int8send(total) || int8send(coalesce(lo,0)) || int8send(coalesce(hi,0)),
    ''::bytea ORDER BY minute)"""
EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF, FORMAT JSON) "


def connect(dsn: str):
    """Connect to the experiment schema on the specified PostgreSQL instance."""
    conn = psycopg.connect(dsn, autocommit=True)
    conn.execute("SET search_path TO velocity_gate2, pg_catalog")
    return conn


def setup(conn):
    """Create one immutable event fixture and equivalent summary representations."""
    conn.execute(f"""
        CREATE SCHEMA velocity_gate2;
        CREATE TABLE events (
            tenant int NOT NULL, kind int NOT NULL, entity bigint NOT NULL,
            t bigint NOT NULL, id bigint NOT NULL, amount bigint,
            PRIMARY KEY (tenant,kind,entity,t,id)
        );
        CREATE TABLE tiles (
            tenant int NOT NULL, kind int NOT NULL, entity bigint NOT NULL, minute bigint NOT NULL,
            n bigint NOT NULL, nn bigint NOT NULL, total bigint NOT NULL, lo bigint, hi bigint,
            PRIMARY KEY (tenant,kind,entity,minute)
        );
        CREATE TABLE packs (
            tenant int NOT NULL, kind int NOT NULL, entity bigint NOT NULL, block bigint NOT NULL,
            payload bytea NOT NULL CHECK (octet_length(payload) <= {PACK_WIDTH * PACK_ENTRY.size}),
            PRIMARY KEY (tenant,kind,entity,block)
        );
        ALTER TABLE packs ALTER COLUMN payload SET STORAGE EXTERNAL;

        INSERT INTO events
        SELECT 1,1,1,(i/100)*{MINUTE}+(i%100)*300000+17,i,
               CASE WHEN i%13<>0 THEN i%20001-10000 END
        FROM generate_series(0::bigint,23999) i
        UNION ALL
        SELECT 1,1,2,i*11*{MINUTE}+300000,i,CASE WHEN i%7<>0 THEN i-60 END
        FROM generate_series(0::bigint,129) i
        UNION ALL
        SELECT 1+(e%3),1+(e%5),e,i*{MINUTE}+15000000,i,i-e
        FROM generate_series(3,98) e CROSS JOIN generate_series(0::bigint,127) i;
        INSERT INTO tiles
        SELECT tenant,kind,entity,t/{MINUTE},count(*),count(amount),coalesce(sum(amount),0),
               min(amount),max(amount)
        FROM events GROUP BY tenant,kind,entity,t/{MINUTE};
        INSERT INTO packs
        SELECT tenant,kind,entity,minute/{PACK_WIDTH},{PACK_PAYLOAD}
        FROM tiles GROUP BY tenant,kind,entity,minute/{PACK_WIDTH};
    """)
    for name in ("events", "tiles", "packs"):
        conn.execute(f"VACUUM ANALYZE {name}")


def query(cursor, sql, params):
    """Return decoded rows and bytes in binary PostgreSQL DataRow messages."""
    cursor.execute(sql, params, prepare=False)
    raw = cursor.pgresult
    size = raw.ntuples * (7 + 4 * raw.nfields)
    size += sum(len(raw.get_value(row, col) or b"")
                for row in range(raw.ntuples) for col in range(raw.nfields))
    return cursor.fetchall(), size


def counters(conn):
    """Read relation-level index traversals and heap, index and TOAST buffer counters."""
    conn.execute("SELECT pg_stat_clear_snapshot()")
    return {
        row[0]: row[1:] for row in conn.execute("""
            SELECT io.relname, st.seq_scan, st.idx_scan, ix.idx_tup_read, ix.idx_tup_fetch,
                   io.heap_blks_hit, io.heap_blks_read, io.idx_blks_hit, io.idx_blks_read,
                   coalesce(io.toast_blks_hit,0),coalesce(io.toast_blks_read,0),
                   coalesce(io.tidx_blks_hit,0),coalesce(io.tidx_blks_read,0)
            FROM pg_statio_user_tables io
            JOIN pg_stat_user_tables st ON st.relid=io.relid
            JOIN pg_stat_user_indexes ix ON ix.relid=io.relid
            WHERE io.schemaname='velocity_gate2' AND io.relname IN ('events','tiles','packs')
        """)
    }


def await_fixture_stats(conn):
    """Wait for the setup backend's asynchronous statistics before taking a baseline."""
    deadline = monotonic() + 5
    while True:
        conn.execute("SELECT pg_stat_clear_snapshot()")
        ready = conn.execute("""SELECT count(*) FROM pg_stat_user_tables
            WHERE schemaname='velocity_gate2' AND relname IN ('events','tiles','packs')
              AND n_tup_ins>0 AND analyze_count>0""").fetchone()[0]
        if ready == 3:
            return
        if monotonic() >= deadline:
            raise RuntimeError("PostgreSQL fixture statistics did not flush")
        sleep(0.05)


def measure(dsn, observer, statements):
    """Collect counters for the real fetch before generating explanatory plans."""
    before = counters(observer)
    with connect(dsn) as conn, conn.cursor(binary=True) as cursor:
        results = [query(cursor, sql, params) for sql, params, _ in statements]
    deadline = monotonic() + 5
    touched = {table for _, _, table in statements}
    while True:
        after = counters(observer)
        if all(sum(after[table][:2]) > sum(before[table][:2]) for table in touched):
            break
        if monotonic() >= deadline:
            raise RuntimeError("PostgreSQL scan counters did not flush")
        sleep(0.05)
    labels = ("seq_scans", "idx_scans", "idx_tup_read", "idx_tup_fetch",
              "heap_hits", "heap_reads", "index_hits", "index_reads",
              "toast_hits", "toast_reads", "toast_index_hits", "toast_index_reads")
    stats = {table: dict(zip(labels, (a-b for a, b in zip(after[table], before[table]))))
             for table in sorted(touched)}
    return [rows for rows, _ in results], {
        "data_row_bytes": sum(size for _, size in results),
        "counters": stats,
    }


def state(events, summaries=()):
    """Fold sufficient statistics for the six exact Java aggregate operations."""
    values = [amount for _, _, amount in events if amount is not None]
    rows, count, total = len(events), len(values), sum(values)
    low, high = min(values, default=None), max(values, default=None)
    for _, n, nn, subtotal, lo, hi in summaries:
        rows, count, total = rows + n, count + nn, total + subtotal
        if nn:
            low = lo if low is None else min(low, lo)
            high = hi if high is None else max(high, hi)
    return rows, count, total if count else None, low, high


def compare(dsn, observer, entity):
    """Compare a four-hour nonaligned interval on an isolated dense or sparse key."""
    start, end = 1_000_123, 240 * MINUTE - 789
    first, last = (start + MINUTE - 1) // MINUTE, end // MINUTE
    edge = EVENTS + " UNION ALL " + EVENTS
    edges = (edge, (entity, start, first * MINUTE, entity, last * MINUTE, end), "events")
    layout = {
        "events": [(EVENTS, (entity, start, end), "events")],
        "tile_rows": [(TILES, (entity, list(range(first, last))), "tiles"), edges],
        "packed_tiles": [(PACKS, (entity, first // PACK_WIDTH, (last - 1) // PACK_WIDTH), "packs"), edges],
    }
    result, expected = {}, None
    for name, statements in layout.items():
        rows, stats = measure(dsn, observer, statements)
        if name == "events":
            expected = state(rows[0])
            stats["event_rows"] = len(rows[0])
        else:
            summaries = rows[0]
            if name == "packed_tiles":
                summaries = [entry for (payload,) in rows[0] for entry in PACK_ENTRY.iter_unpack(payload)]
            exact = [entry for entry in summaries if first <= entry[0] < last]
            if state(rows[1], exact) != expected:
                raise AssertionError(f"{name} disagrees with event rows on entity {entity}")
            stats.update(event_rows=len(rows[1]), requested_keys=last-first if name == "tile_rows"
                         else (last-1)//PACK_WIDTH - first//PACK_WIDTH + 1,
                         selected_summaries=len(exact), decoded_summaries=len(summaries),
                         summary_rows=len(rows[0]))
        result[name] = stats
    return result, layout


def wal(conn):
    """Measure statement WAL for one late event batch and alternative summary updates."""
    statements = {
        "append_100_events": f"""INSERT INTO events
            SELECT 1,1,1,100*{MINUTE}::bigint+i,900000000+i,-7 FROM generate_series(1,100) i""",
        "update_tile": """UPDATE tiles SET n=n+100,nn=nn+100,total=total-700,
            lo=least(lo,-7),hi=greatest(hi,-7) WHERE tenant=1 AND kind=1 AND entity=1 AND minute=100""",
    }
    result = {}
    for name, statement in statements.items():
        conn.execute("CHECKPOINT")
        with conn.transaction(force_rollback=True):
            result[name] = conn.execute(EXPLAIN + statement).fetchone()[0][0]
    conn.execute("CHECKPOINT")
    with conn.transaction(force_rollback=True):
        conn.execute(statements["update_tile"])
        payload = conn.execute(f"""SELECT {PACK_PAYLOAD} FROM tiles
            WHERE tenant=1 AND kind=1 AND entity=1 AND minute BETWEEN 64 AND 127""").fetchone()[0]
        result["replace_pack"] = conn.execute(EXPLAIN + """
            UPDATE packs SET payload=%s WHERE tenant=1 AND kind=1 AND entity=1 AND block=1
        """, (payload,)).fetchone()[0][0]
    return result


def visibility(dsn, observer):
    """Force writer, reader and compactor snapshots to overlap without timing assumptions."""
    observer.execute("""
        CREATE TABLE head (covered bigint PRIMARY KEY);
        CREATE TABLE base (covered bigint PRIMARY KEY, n bigint NOT NULL, total bigint NOT NULL);
        CREATE TABLE delta (seq bigint PRIMARY KEY, t bigint NOT NULL, amount bigint NOT NULL);
        INSERT INTO head VALUES (1);
        INSERT INTO base VALUES (1,1,19);
        INSERT INTO delta VALUES (2,100,21)
    """)
    read = """SELECT h.covered, b.n+count(d.seq), b.total+coalesce(sum(d.amount),0)
        FROM head h JOIN base b USING (covered) LEFT JOIN delta d ON d.seq>h.covered
        GROUP BY h.covered,b.n,b.total"""
    checked = {}

    def check(label, conn, expected):
        actual = tuple(map(int, conn.execute(read).fetchone()))
        if actual != expected:
            raise AssertionError(f"{label}: expected {expected}, got {actual}")
        checked[label] = actual

    with ExitStack() as stack:
        writer, reader, compactor = [stack.enter_context(connect(dsn)) for _ in range(3)]
        writer.execute("BEGIN")
        writer.execute("INSERT INTO delta VALUES (3,50,13)")
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        check("uncommitted_delta_hidden", reader, (1, 2, 40))
        writer.execute("COMMIT")
        check("fresh_reader_after_ack", observer, (1, 3, 53))
        check("pinned_before_ack", reader, (1, 2, 40))
        reader.execute("COMMIT")

        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        check("pinned_before_publication", reader, (1, 3, 53))
        old_base = observer.execute("SELECT total FROM head JOIN base USING (covered)").fetchone()[0]
        compactor.execute("BEGIN")
        compactor.execute("""INSERT INTO base
            SELECT 3,b.n+count(d.seq),b.total+coalesce(sum(d.amount),0) FROM base b
            JOIN delta d ON d.seq>b.covered AND d.seq<=3 WHERE b.covered=1 GROUP BY b.n,b.total;
            UPDATE head SET covered=3;
            DELETE FROM base WHERE covered=1;
            DELETE FROM delta WHERE seq<=3
        """)
        check("staged_publication_hidden", observer, (1, 3, 53))
        writer.execute("INSERT INTO delta VALUES (4,49,29)")
        check("fresh_delta_during_publication", observer, (1, 4, 82))
        compactor.execute("COMMIT")
        check("reader_spanning_publication", reader, (1, 3, 53))
        check("fresh_reader_after_publication", observer, (3, 4, 82))
        new_delta = observer.execute("SELECT sum(amount) FROM head JOIN delta ON seq>covered").fetchone()[0]
        checked["split_snapshot_wrong_total"] = int(old_base + new_delta)
        if checked["split_snapshot_wrong_total"] != 48:
            raise AssertionError("split snapshot did not exhibit the expected lost prefix")
        reader.execute("COMMIT")
    return checked


def main():
    """Run once in a fresh disposable database and emit reproducible JSON evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True, help="libpq DSN for a fresh disposable database")
    args = parser.parse_args()
    with connect(args.dsn) as setup_conn:
        setup(setup_conn)
    with connect(args.dsn) as conn:
        result = {"version": conn.execute("SELECT version()").fetchone()[0]}
        await_fixture_stats(conn)
        layouts = {}
        for workload, entity in (("dense", 1), ("sparse", 2)):
            result[workload], layouts[workload] = compare(args.dsn, conn, entity)
        for workload, layout in layouts.items():
            for name, statements in layout.items():
                result[workload][name]["plans"] = [
                    conn.execute(EXPLAIN + sql, params, prepare=False).fetchone()[0][0]
                    for sql, params, _ in statements
                ]
        result["storage"] = {
            name: dict(zip(("rows", "heap_bytes", "index_bytes", "toast_total_bytes",
                            "total_bytes", "avg_tuple_bytes"),
                           conn.execute(f"""SELECT count(*), pg_relation_size(%(name)s),
                           pg_indexes_size(%(name)s), (SELECT coalesce(pg_total_relation_size(reltoastrelid),0)
                           FROM pg_class WHERE oid=%(name)s::regclass), pg_total_relation_size(%(name)s),
                           round(avg(pg_column_size(whole_row)),2)::text FROM {name} whole_row
                           """, {"name": name}).fetchone()))
            for name in ("events", "tiles", "packs")
        }
        result["wal"] = wal(conn)
        result["visibility"] = visibility(args.dsn, conn)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
