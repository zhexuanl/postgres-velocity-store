"""Measure exact fixed-tile reads and byte-bounded adaptive packs on PostgreSQL."""

import argparse
import json

from pg_gate2 import EVENTS, EXPLAIN, MINUTE, PACK_ENTRY, PACK_PAYLOAD, SCOPE, TILES
from pg_gate2 import connect, query, setup, state


PACK_BYTES = 1536
TILE_RANGE = f"""SELECT minute,n,nn,total,lo,hi FROM tiles
    WHERE {SCOPE} AND minute >= %s AND minute < %s"""
ADAPTIVE_RANGE = """SELECT payload FROM (
    (SELECT last_minute,payload FROM adaptive
     WHERE tenant=1 AND kind=1 AND entity=%(entity)s AND first_minute < %(first)s
     ORDER BY first_minute DESC LIMIT 1)
    UNION ALL
    SELECT last_minute,payload FROM adaptive
    WHERE tenant=1 AND kind=1 AND entity=%(entity)s
      AND first_minute >= %(first)s AND first_minute < %(last)s
) candidates WHERE last_minute >= %(first)s"""


def pack_fixture(conn):
    """Group occupied minute states by encoded bytes within each full entity key.

    Args:
        conn: Autocommit connection with the Gate 2 fixture in its search path.
    """
    conn.execute(f"""
        CREATE TABLE adaptive (
            tenant int NOT NULL, kind int NOT NULL, entity bigint NOT NULL,
            first_minute bigint NOT NULL, last_minute bigint NOT NULL,
            payload bytea NOT NULL CHECK (octet_length(payload) <= {PACK_BYTES}),
            PRIMARY KEY (tenant,kind,entity,first_minute)
        );
        ALTER TABLE adaptive ALTER COLUMN payload SET STORAGE EXTERNAL;
        INSERT INTO adaptive
        SELECT tenant,kind,entity,min(minute),max(minute),{PACK_PAYLOAD}
        FROM (
            SELECT *, (row_number() OVER (
                PARTITION BY tenant,kind,entity ORDER BY minute
            )-1)/{PACK_BYTES // PACK_ENTRY.size} AS pack_id
            FROM tiles
        ) occupied
        GROUP BY tenant,kind,entity,pack_id
        ORDER BY tenant,kind,entity,min(minute);
    """)
    conn.execute("VACUUM ANALYZE adaptive")


def fetch(conn, statements):
    """Collect ordinary binary responses and accompanying server plans.

    Args:
        conn: Connection to the analyzed fixture.
        statements: Ordered SQL and parameter pairs to execute.

    Returns:
        Decoded rows by statement, and aggregate DataRow bytes and plan buffers.
    """
    with conn.cursor(binary=True) as cursor:
        responses = [query(cursor, sql, params) for sql, params in statements]
    plans = [conn.execute(EXPLAIN + sql, params, prepare=False).fetchone()[0][0]
             for sql, params in statements]
    return [rows for rows, _ in responses], {
        "data_row_bytes": sum(size for _, size in responses),
        "shared_hits": sum(p["Plan"]["Shared Hit Blocks"] for p in plans),
        "shared_reads": sum(p["Plan"]["Shared Read Blocks"] for p in plans),
        "plans": plans,
    }


def compare(conn, entity, start, end):
    """Verify each read path against all five sufficient statistics of raw history.

    Args:
        conn: Connection to the analyzed fixture.
        entity: Fixture key within tenant and kind 1.
        start: Inclusive event-time bound in microseconds.
        end: Exclusive event-time bound in microseconds.

    Returns:
        Read costs and plans by layout, including the raw control.
    """
    first, last = (start + MINUTE - 1) // MINUTE, end // MINUTE
    if first >= last:
        raise ValueError("Probe windows must contain a complete minute")
    events, event_stats = fetch(conn, [(EVENTS, (entity, start, end))])
    expected = state(events[0])
    result = {"events": dict(event_stats, event_rows=len(events[0]))}
    edges = (EVENTS + " UNION ALL " + EVENTS,
             (entity, start, first * MINUTE, entity, last * MINUTE, end))
    statements = {
        "tile_any": (TILES, (entity, list(range(first, last)))),
        "tile_range": (TILE_RANGE, (entity, first, last)),
        "adaptive": (ADAPTIVE_RANGE, dict(entity=entity, first=first, last=last)),
    }
    for name, summary in statements.items():
        (summaries, raw_edges), stats = fetch(conn, [summary, edges])
        decoded = summaries
        clipped = summaries
        if name == "adaptive":
            decoded = [entry for (payload,) in summaries for entry in PACK_ENTRY.iter_unpack(payload)]
            clipped = [entry for entry in decoded if first <= entry[0] < last]
        if len({entry[0] for entry in clipped}) != len(clipped) or state(raw_edges, clipped) != expected:
            raise AssertionError(f"{name} disagrees with raw history on {entity=} {start=} {end=}")
        result[name] = dict(stats, summary_rows=len(summaries), event_rows=len(raw_edges),
                            decoded_minutes=len(decoded), used_minutes=len(clipped))
    return result


def rewrite_wal(conn):
    """Measure first-touch WAL for one summary change on a dense historical minute.

    Args:
        conn: Autocommit connection with permission to issue CHECKPOINT.

    Returns:
        Execution plans for the two updates and the replacement payload size.
    """
    update_tile = """UPDATE tiles SET n=n+100,nn=nn+100,total=total-700,
        lo=least(lo,-7),hi=greatest(hi,-7)
        WHERE tenant=1 AND kind=1 AND entity=1 AND minute=100"""
    pack = conn.execute("""SELECT first_minute,last_minute FROM adaptive
        WHERE tenant=1 AND kind=1 AND entity=1 AND 100 BETWEEN first_minute AND last_minute
    """).fetchone()
    update_adaptive = """UPDATE adaptive SET payload=%s
        WHERE tenant=1 AND kind=1 AND entity=1 AND first_minute=%s"""
    conn.execute("CHECKPOINT")
    with conn.transaction(force_rollback=True):
        tile = conn.execute(EXPLAIN + update_tile).fetchone()[0][0]
        payload = conn.execute(f"""SELECT {PACK_PAYLOAD} FROM tiles
            WHERE tenant=1 AND kind=1 AND entity=1 AND minute BETWEEN %s AND %s
        """, pack).fetchone()[0]
    conn.execute("CHECKPOINT")
    with conn.transaction(force_rollback=True):
        adaptive = conn.execute(EXPLAIN + update_adaptive, (payload, pack[0])).fetchone()[0][0]
    return {"tile": tile, "adaptive": adaptive, "payload_bytes": len(payload)}


def main():
    """Run the read and rewrite comparison in a fresh disposable database."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True, help="libpq DSN for a fresh disposable database")
    args = parser.parse_args()
    with connect(args.dsn) as conn:
        conn.execute("SET jit=off")
        conn.execute("SET max_parallel_workers_per_gather=0")
        setup(conn)
        pack_fixture(conn)
        result = {"version": conn.execute("SELECT version()").fetchone()[0]}
        result["storage"] = {
            name: dict(zip(("rows", "heap_bytes", "index_bytes", "toast_heap_bytes",
                            "toast_total_bytes", "total_bytes"),
                      conn.execute(f"""SELECT count(*),pg_relation_size(%(name)s),
                      pg_indexes_size(%(name)s),
                      coalesce(pg_relation_size(reltoastrelid),0),
                      coalesce(pg_total_relation_size(reltoastrelid),0),
                      pg_total_relation_size(%(name)s)
                      FROM {name} CROSS JOIN pg_class
                      WHERE oid=%(name)s::regclass GROUP BY reltoastrelid
                      """, {"name": name}).fetchone()))
            for name in ("tiles", "adaptive")
        }
        for key, entity in (("dense", 1), ("sparse", 2)):
            result[key] = {
                "wide": compare(conn, entity, 1_000_123, 240 * MINUTE - 789),
                "narrow": compare(conn, entity, 98 * MINUTE + 1, 103 * MINUTE - 1),
            }
        result["sparse"]["pack_gap"] = compare(conn, 2, 350 * MINUTE + 1, 352 * MINUTE + 300_000)
        result["sparse"]["all_null"] = compare(conn, 2, 76 * MINUTE + 1, 78 * MINUTE)
        result["wal"] = rewrite_wal(conn)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
