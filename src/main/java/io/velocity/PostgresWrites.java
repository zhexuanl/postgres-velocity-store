package io.velocity;

import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

/** Serializes receipt admission and fixed-minute tile publication for one entity at a time. */
final class PostgresWrites {
    private static final String ENTITY = "tenant = ? AND entity_type = ? AND entity_id = ?";
    private static final int MAX_TEXT_BYTES = 256;
    private static final int MAX_BATCH_SIZE = 1_000;
    private static final int MAX_MIGRATION_BYTES = 64 * 1_024;
    private static final int MAX_TIMEOUT_SECONDS = Integer.MAX_VALUE / 1_000;

    private PostgresWrites() {}

    static void initialize(DataSource source, Timeouts timeouts) throws SQLException {
        String migration;
        try (var stream = PostgresWrites.class.getResourceAsStream("V001.sql")) {
            if (stream == null) {
                throw new SQLException("Missing PostgreSQL migration V001.sql");
            }
            byte[] contents = stream.readNBytes(MAX_MIGRATION_BYTES + 1);
            if (contents.length > MAX_MIGRATION_BYTES) {
                throw new SQLException("PostgreSQL migration V001.sql exceeds its size limit");
            }
            migration = new String(contents, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new SQLException("Cannot read PostgreSQL migration V001.sql", e);
        }
        transaction(source, timeouts, connection -> {
            try (var statement = connection.createStatement()) {
                try (var encoding = statement.executeQuery("SHOW server_encoding")) {
                    if (!encoding.next() || !"UTF8".equals(encoding.getString(1))) {
                        throw new SQLException(
                                "velocity requires a UTF-8 PostgreSQL database", "0A000");
                    }
                }
                // IF NOT EXISTS alone races when two transactions create the same catalog entry.
                statement.execute("SELECT pg_advisory_xact_lock(1986358383, 1)");
                statement.execute(migration);
            }
            return null;
        });
    }

    /** Rejects empty batches because sequence admission and its lock require an entity. */
    static List<Long> append(DataSource source, List<Event> events, int overlayLimit,
            Timeouts timeouts) throws SQLException {
        if (events.isEmpty() || events.size() > MAX_BATCH_SIZE) {
            throw new IllegalArgumentException("append requires between 1 and 1000 contributions");
        }
        if (overlayLimit <= 0) {
            throw new IllegalArgumentException("overlay limit must be positive");
        }
        var batch = List.copyOf(events);
        Entity entity = batch.getFirst().entity();
        validateEntity(entity);
        var eventIds = new HashSet<String>();
        for (Event event : batch) {
            if (!entity.equals(event.entity()) || !eventIds.add(event.id())) {
                throw new IllegalArgumentException(
                        "batch must contain distinct event IDs for one entity");
            }
            if (event.micros() < TemporalIndex.MIN_TIME
                    || event.micros() >= TemporalIndex.MAX_TIME_EXCLUSIVE) {
                throw new IllegalArgumentException("event time outside temporal index");
            }
            validateText(event.id());
            validateText(event.currency());
        }
        String[] batchEventIds = eventIds.toArray(String[]::new);
        return transaction(source, timeouts, connection ->
                appendLocked(connection, entity, batch, batchEventIds, overlayLimit));
    }

    private static List<Long> appendLocked(Connection connection, Entity entity, List<Event> batch,
            String[] eventIds, int overlayLimit) throws SQLException {
        try (var create = connection.prepareStatement("""
                INSERT INTO velocity.entity_head (tenant, entity_type, entity_id) VALUES (?, ?, ?)
                ON CONFLICT (tenant, entity_type, entity_id) DO NOTHING
                """)) {
            bindEntity(create, entity);
            int created = create.executeUpdate();
            if (created != 0 && created != 1) {
                throw new SQLException(
                        "unexpected entity head insertion count: " + created, "XX000");
            }
        }
        // A separate READ COMMITTED statement sees a head inserted by a concurrent writer.
        Head head = lockHead(connection, entity);
        if (head == null) {
            throw new SQLException("missing entity head during append", "XX000");
        }
        Map<String, Receipt> receipts = receipts(connection, entity, eventIds);
        for (Event event : batch) {
            Receipt existing = receipts.get(event.id());
            if (existing != null && !existing.event().equals(event)) {
                throw new IllegalArgumentException("event ID conflicts with stored contribution");
            }
        }
        int additions = batch.size() - receipts.size();
        if (additions > 0 && additions > overlayLimit - (head.last() - head.covered())) {
            throw new SQLException("entity overlay limit reached", "54000");
        }
        return appendInsert(connection, entity, batch, head.last(), receipts, additions);
    }

    private static List<Long> appendInsert(Connection connection, Entity entity, List<Event> batch,
            long lastSequence, Map<String, Receipt> receipts, int additions) throws SQLException {
        long sequence = lastSequence;
        var sequences = new ArrayList<Long>(batch.size());
        try (var insert = connection.prepareStatement("""
                INSERT INTO velocity.contribution
                    (tenant, entity_type, entity_id, event_id, seq, micros,
                     currency, amount, failed)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)) {
            bindEntity(insert, entity);
            for (Event event : batch) {
                Receipt existing = receipts.get(event.id());
                if (existing != null) {
                    sequences.add(existing.sequence());
                    continue;
                }
                sequence = Math.incrementExact(sequence);
                insert.setString(4, event.id());
                insert.setLong(5, sequence);
                insert.setLong(6, event.micros());
                insert.setString(7, event.currency());
                insert.setObject(8, event.amount(), Types.BIGINT);
                insert.setBoolean(9, event.failed());
                insert.addBatch();
                sequences.add(sequence);
            }
            if (additions > 0) {
                appendCheckBatch(insert.executeBatch(), additions);
                try (var update = connection.prepareStatement(
                        "UPDATE velocity.entity_head SET last_seq = ? WHERE " + ENTITY)) {
                    update.setLong(1, sequence);
                    bindEntity(update, 2, entity);
                    updateHead(update);
                }
            }
        }
        return List.copyOf(sequences);
    }

    private static void appendCheckBatch(int[] counts, int expected) throws SQLException {
        if (counts.length != expected) {
            throw new SQLException("unexpected contribution batch size: " + counts.length, "XX000");
        }
        for (int count : counts) {
            if (count != 1 && count != Statement.SUCCESS_NO_INFO) {
                throw new SQLException(
                        "unexpected contribution insertion count: " + count, "XX000");
            }
        }
    }

    private static Map<String, Receipt> receipts(Connection connection, Entity entity, String[] ids)
            throws SQLException {
        var result = new HashMap<String, Receipt>();
        try (var select = connection.prepareStatement(
                "SELECT event_id, seq, micros, currency, amount, failed "
                + "FROM velocity.contribution WHERE " + ENTITY + " AND event_id = ANY (?)")) {
            bindEntity(select, entity);
            var array = connection.createArrayOf("text", ids);
            try {
                select.setArray(4, array);
                try (var rows = select.executeQuery()) {
                    for (int count = 0; rows.next(); count++) {
                        if (count == ids.length) {
                            throw new SQLException(
                                    "too many persisted receipts for a batch", "XX000");
                        }
                        String eventId = rows.getString(1);
                        var event = new Event(entity, eventId, rows.getLong(3), rows.getString(4),
                                rows.getObject(5, Long.class), rows.getBoolean(6));
                        result.put(eventId, new Receipt(rows.getLong(2), event));
                    }
                }
            } finally {
                array.free();
            }
        }
        return result;
    }

    /** Returns the published prefix, or zero when the entity has never received a contribution. */
    static long compact(DataSource source, Entity entity, Timeouts timeouts) throws SQLException {
        validateEntity(entity);
        return transaction(source, timeouts, connection -> {
            Head head = lockHead(connection, entity);
            if (head == null) {
                return 0L;
            }
            if (head.last() != head.covered()) {
                try (var publish = connection.prepareStatement("""
                        INSERT INTO velocity.tile AS old
                            (tenant, entity_type, entity_id, currency, tile_start, failed_only,
                             rows, amounts, total, lo, hi)
                        SELECT tenant, entity_type, entity_id, currency,
                               micros - ((micros % 60000000 + 60000000) % 60000000) AS tile_start,
                               failed_only, count(*), count(amount), coalesce(sum(amount), 0),
                               min(amount), max(amount)
                        FROM velocity.contribution
                        CROSS JOIN (VALUES (false), (true)) AS predicates(failed_only)
                        WHERE tenant = ? AND entity_type = ? AND entity_id = ?
                          AND seq > ? AND seq <= ?
                          AND (NOT failed_only OR failed)
                        GROUP BY tenant, entity_type, entity_id, currency, tile_start, failed_only
                        ON CONFLICT (
                            tenant, entity_type, entity_id, currency, tile_start, failed_only)
                        DO UPDATE SET rows = old.rows + excluded.rows,
                                      amounts = old.amounts + excluded.amounts,
                                      total = old.total + excluded.total,
                                      lo = least(old.lo, excluded.lo),
                                      hi = greatest(old.hi, excluded.hi)
                        """)) {
                    bindEntity(publish, entity);
                    publish.setLong(4, head.covered());
                    publish.setLong(5, head.last());
                    if (publish.executeLargeUpdate() <= 0) {
                        throw new SQLException("uncovered prefix produced no tiles", "XX000");
                    }
                }
                try (var update = connection.prepareStatement(
                        "UPDATE velocity.entity_head SET covered_seq = last_seq WHERE " + ENTITY)) {
                    bindEntity(update, entity);
                    updateHead(update);
                }
            }
            return head.last();
        });
    }

    static void validateEntity(Entity entity) {
        validateText(entity.tenant());
        validateText(entity.type());
        validateText(entity.id());
    }

    static void validateText(String value) {
        if (value.length() > MAX_TEXT_BYTES || value.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT_BYTES) {
            throw new IllegalArgumentException(
                    "velocity identifiers must be valid UTF-8 without NUL and at most 256 bytes");
        }
    }

    private static void updateHead(PreparedStatement update) throws SQLException {
        int updated = update.executeUpdate();
        if (updated != 1) {
            throw new SQLException("unexpected entity head update count: " + updated, "XX000");
        }
    }

    private static Head lockHead(Connection connection, Entity entity) throws SQLException {
        try (var select = connection.prepareStatement(
                "SELECT last_seq, covered_seq FROM velocity.entity_head WHERE "
                        + ENTITY + " FOR UPDATE")) {
            bindEntity(select, entity);
            try (var rows = select.executeQuery()) {
                return rows.next() ? new Head(rows.getLong(1), rows.getLong(2)) : null;
            }
        }
    }

    private static void bindEntity(PreparedStatement statement, Entity entity) throws SQLException {
        bindEntity(statement, 1, entity);
    }

    private static void bindEntity(PreparedStatement statement, int first, Entity entity)
            throws SQLException {
        statement.setString(first, entity.tenant());
        statement.setString(first + 1, entity.type());
        statement.setString(first + 2, entity.id());
    }

    private static <T> T transaction(DataSource source, Timeouts timeouts, Transaction<T> operation)
            throws SQLException {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try {
                try (var settings = connection.createStatement()) {
                    settings.setQueryTimeout(timeouts.statementSeconds());
                    settings.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED; "
                            + "SET LOCAL synchronous_commit = on; "
                            + "SET LOCAL statement_timeout = '"
                            + timeouts.statementSeconds() + "s'; "
                            + "SET LOCAL lock_timeout = '" + timeouts.lockSeconds() + "s'");
                }
                T result = operation.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error e) {
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                }
                throw e;
            }
        }
    }

    record Timeouts(int statementSeconds, int lockSeconds) {
        Timeouts {
            if (statementSeconds <= 0 || statementSeconds > MAX_TIMEOUT_SECONDS) {
                throw new IllegalArgumentException("statement timeout outside PostgreSQL range");
            }
            if (lockSeconds <= 0 || lockSeconds >= statementSeconds) {
                throw new IllegalArgumentException(
                        "lock timeout must be positive and below statement timeout");
            }
        }
    }

    private record Head(long last, long covered) {}

    private record Receipt(long sequence, Event event) {}

    private interface Transaction<T> {
        T run(Connection connection) throws SQLException;
    }
}
