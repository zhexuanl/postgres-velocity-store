package io.velocity;

import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import io.velocity.Velocity.Rational;
import io.velocity.Velocity.Window;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;

/** Exact velocity queries and durable contributions on one PostgreSQL primary. */
public final class PostgresVelocityStore {
    static final long MINUTE = 60_000_000L;
    private static final long MAX_WINDOW = 365 * 24 * 60 * MINUTE;
    private static final int MAX_FEATURES = 1024;
    private static final int DEFAULT_STATEMENT_TIMEOUT_SECONDS = 30;
    private static final int DEFAULT_LOCK_TIMEOUT_SECONDS = 5;

    private static final String READ = """
            WITH entity AS (
                SELECT * FROM velocity.entity_head
                WHERE tenant = ? AND entity_type = ? AND entity_id = ?
            ), complete AS (
                SELECT * FROM
                    unnest(?::text[], ?::bigint[], ?::bigint[], ?::boolean[], ?::boolean[])
                    AS span(currency, lo, hi, all_rows, failed_rows)
            ), edges AS (
                SELECT * FROM
                    unnest(?::text[], ?::bigint[], ?::bigint[], ?::boolean[], ?::boolean[])
                    AS span(currency, lo, hi, all_rows, failed_rows)
            ), requested AS (
                SELECT * FROM complete UNION ALL SELECT * FROM edges
            )
            SELECT t.currency, t.tile_start AS tick, t.failed_only AS failed, false AS raw,
                   t.rows, t.amounts, t.total, t.lo, t.hi
            FROM entity h JOIN velocity.tile t USING (tenant, entity_type, entity_id)
            JOIN complete s ON t.currency = s.currency
              AND t.tile_start >= s.lo AND t.tile_start < s.hi
              AND CASE WHEN t.failed_only THEN s.failed_rows ELSE s.all_rows END
            UNION ALL
            SELECT e.currency, e.micros, e.failed, true, 0, 0, 0, e.amount, NULL
            FROM entity h JOIN velocity.contribution e USING (tenant, entity_type, entity_id)
            JOIN edges s ON e.currency = s.currency AND e.micros >= s.lo AND e.micros < s.hi
              AND (s.all_rows OR (s.failed_rows AND e.failed))
            WHERE e.seq <= h.covered_seq
            UNION ALL
            SELECT e.currency, e.micros, e.failed, true, 0, 0, 0, e.amount, NULL
            FROM entity h JOIN velocity.contribution e USING (tenant, entity_type, entity_id)
            WHERE e.seq > h.covered_seq AND e.seq <= h.last_seq
              AND EXISTS (SELECT FROM requested s
                          WHERE e.currency = s.currency AND e.micros >= s.lo AND e.micros < s.hi
                            AND (s.all_rows OR (s.failed_rows AND e.failed)))
            LIMIT ?
            """;

    private final DataSource dataSource;
    private final int maxOverlayRows;
    private final int maxReadRows;
    private final PostgresWrites.Timeouts timeouts;

    /**
     * Creates a client with 30-second statement and 5-second write lock guards.
     *
     * @param dataSource connections to a UTF-8 PostgreSQL primary with bounded acquisition,
     *     socket read, and cancellation timeouts
     * @param maxOverlayRows maximum uncovered contributions admitted per entity by this writer
     * @param maxReadRows maximum persisted state and projection rows consumed per request
     */
    public PostgresVelocityStore(DataSource dataSource, int maxOverlayRows, int maxReadRows) {
        this(dataSource, maxOverlayRows, maxReadRows, DEFAULT_STATEMENT_TIMEOUT_SECONDS,
                DEFAULT_LOCK_TIMEOUT_SECONDS);
    }

    /**
     * Creates a client with explicit database operation guards.
     *
     * @param dataSource connections to a UTF-8 PostgreSQL primary with bounded acquisition,
     *     socket read, and cancellation timeouts
     * @param maxOverlayRows maximum uncovered contributions admitted per entity by this writer
     * @param maxReadRows maximum persisted state and projection rows consumed per request
     * @param statementTimeoutSeconds positive execution limit for each SQL statement
     * @param lockTimeoutSeconds positive limit for each lock wait in a write or schema transaction,
     *     strictly below the statement timeout
     * @throws IllegalArgumentException if a row budget or timeout is outside supported bounds
     */
    public PostgresVelocityStore(DataSource dataSource, int maxOverlayRows, int maxReadRows,
            int statementTimeoutSeconds, int lockTimeoutSeconds) {
        this.dataSource = Objects.requireNonNull(dataSource);
        if (maxOverlayRows <= 0) {
            throw new IllegalArgumentException("overlay row budget must be positive");
        }
        if (maxReadRows <= 0 || maxReadRows == Integer.MAX_VALUE) {
            throw new IllegalArgumentException("read row budget must leave room for an extra row");
        }
        this.maxOverlayRows = maxOverlayRows;
        this.maxReadRows = maxReadRows;
        this.timeouts = new PostgresWrites.Timeouts(statementTimeoutSeconds, lockTimeoutSeconds);
    }

    /**
     * Installs the current schema in a dedicated database.
     *
     * @throws SQLException if schema initialization fails or the server encoding is unsupported
     */
    public void initialize() throws SQLException {
        PostgresWrites.initialize(dataSource, timeouts);
    }

    /**
     * Commits a batch of one to 1,000 distinct contributions for the same entity.
     *
     * @param events ordered contributions or exact retries of committed contributions
     * @return the durable sequence for each input in request order
     * @throws IllegalArgumentException if identity, payload, batch size or time is invalid
     * @throws SQLException if the write fails or the entity overlay budget is exhausted
     */
    public List<Long> append(List<Event> events) throws SQLException {
        return PostgresWrites.append(dataSource, events, maxOverlayRows, timeouts);
    }

    /**
     * Publishes summaries through the entity's latest committed prefix.
     *
     * @param entity entity whose uncovered contributions should be summarized
     * @return highest sequence covered after publication, or zero for an absent entity
     * @throws SQLException if publication fails
     */
    public long compact(Entity entity) throws SQLException {
        return PostgresWrites.compact(dataSource, entity, timeouts);
    }

    /**
     * Evaluates typed features for one entity under one PostgreSQL statement snapshot.
     *
     * @param features ordered feature definitions with windows no longer than 365 days
     * @return exact results in request order, with empty optionals for null values
     * @throws IllegalArgumentException if identifiers are invalid, the request spans entities,
     *     or the request exceeds supported bounds
     * @throws SQLException if retrieval fails or its row budget is exhausted
     */
    public List<Optional<Rational>> evaluate(List<Feature> features) throws SQLException {
        if (features.isEmpty()) {
            return List.of();
        }
        if (features.size() > MAX_FEATURES) {
            throw new IllegalArgumentException("too many features");
        }
        Entity entity = features.getFirst().entity();
        PostgresWrites.validateEntity(entity);
        Map<String, Scope> scopes = new HashMap<>();
        for (Feature feature : features) {
            Window window = feature.window();
            if (!entity.equals(feature.entity())) {
                throw new IllegalArgumentException("features must address one entity");
            }
            if (window.start() < TemporalIndex.MIN_TIME
                    || window.end() > TemporalIndex.MAX_TIME_EXCLUSIVE
                    || window.end() - window.start() > MAX_WINDOW) {
                throw new IllegalArgumentException("feature window outside request bounds");
            }
            PostgresWrites.validateText(feature.currency());
            scopes.computeIfAbsent(feature.currency(), ignored -> new Scope()).register(feature);
        }
        Ranges complete = new Ranges();
        Ranges edges = new Ranges();
        scopes.forEach((currency, scope) -> scope.plan(currency, complete, edges));
        if (!complete.currencies.isEmpty() || !edges.currencies.isEmpty()) {
            read(entity, scopes, complete, edges);
        }
        scopes.values().forEach(Scope::prepare);
        return features.stream().map(feature -> scopes.get(feature.currency()).result(feature))
                .toList();
    }

    private void read(Entity entity, Map<String, Scope> scopes, Ranges complete, Ranges edges)
            throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(READ)) {
            statement.setQueryTimeout(timeouts.statementSeconds());
            statement.setString(1, entity.tenant());
            statement.setString(2, entity.type());
            statement.setString(3, entity.id());
            complete.bind(connection, statement, 4);
            edges.bind(connection, statement, 9);
            statement.setInt(14, maxReadRows + 1);
            try (ResultSet result = statement.executeQuery()) {
                int rows = 0;
                while (result.next()) {
                    if (++rows > maxReadRows) {
                        throw new SQLException("velocity read row budget exhausted", "54000");
                    }
                    scopes.get(result.getString("currency")).add(result);
                }
            }
        }
    }

    private static final class Ranges {
        private final List<String> currencies = new ArrayList<>();
        private final List<Long> lower = new ArrayList<>();
        private final List<Long> upper = new ArrayList<>();
        private final List<Boolean> allRows = new ArrayList<>();
        private final List<Boolean> failedRows = new ArrayList<>();

        void add(String currency, long start, long end, boolean all, boolean failed) {
            if (start == end) {
                return;
            }
            int last = upper.size() - 1;
            if (last >= 0 && currency.equals(currencies.get(last)) && upper.get(last) == start
                    && allRows.get(last) == all && failedRows.get(last) == failed) {
                upper.set(last, end);
                return;
            }
            currencies.add(currency);
            lower.add(start);
            upper.add(end);
            allRows.add(all);
            failedRows.add(failed);
        }

        void bind(Connection connection, PreparedStatement statement, int offset)
                throws SQLException {
            statement.setArray(offset, connection.createArrayOf("text", currencies.toArray()));
            statement.setArray(offset + 1, connection.createArrayOf("int8", lower.toArray()));
            statement.setArray(offset + 2, connection.createArrayOf("int8", upper.toArray()));
            statement.setArray(offset + 3, connection.createArrayOf("bool", allRows.toArray()));
            statement.setArray(offset + 4, connection.createArrayOf("bool", failedRows.toArray()));
        }
    }

    private static final class Scope {
        private final Map<Filter, Set<Window>> definitions = new EnumMap<>(Filter.class);
        private final Map<Filter, IntervalBands> plans = new EnumMap<>(Filter.class);
        private final Map<Filter, IntervalBands.Fold> folds = new EnumMap<>(Filter.class);
        private final Map<Filter, Map<Window, AggregateState>> totals = new EnumMap<>(Filter.class);

        void register(Feature feature) {
            definitions.computeIfAbsent(feature.filter(), filter -> new HashSet<>())
                    .add(feature.window());
        }

        void plan(String currency, Ranges complete, Ranges edges) {
            definitions.forEach((filter, windows) -> plans.put(filter, new IntervalBands(windows)));
            IntervalBands all = plans.get(Filter.ALL);
            IntervalBands failed = plans.get(Filter.FAILED);
            Set<Window> distinct = new HashSet<>();
            definitions.values().forEach(distinct::addAll);
            // A minute tile can supply a band only when no requested endpoint splits the tile.
            for (Window band : new IntervalBands(distinct).elementaryRanges()) {
                long start = band.start();
                long end = band.end();
                boolean includeAll = all != null && all.contains(start, end);
                boolean includeFailed = failed != null && failed.contains(start, end);
                long firstTile = start + Math.floorMod(-start, MINUTE);
                long endTile = end - Math.floorMod(end, MINUTE);
                if (firstTile >= endTile) {
                    edges.add(currency, start, end, includeAll, includeFailed);
                } else {
                    edges.add(currency, start, firstTile, includeAll, includeFailed);
                    complete.add(currency, firstTile, endTile, includeAll, includeFailed);
                    edges.add(currency, endTile, end, includeAll, includeFailed);
                }
            }
        }

        void add(ResultSet result) throws SQLException {
            long tick = result.getLong("tick");
            boolean failed = result.getBoolean("failed");
            if (result.getBoolean("raw")) {
                Long amount = result.getObject("lo", Long.class);
                IntervalBands all = plans.get(Filter.ALL);
                if (all != null) {
                    all.add(tick, amount);
                }
                IntervalBands failures = plans.get(Filter.FAILED);
                if (failed && failures != null) {
                    failures.add(tick, amount);
                }
            } else {
                IntervalBands bands = plans.get(failed ? Filter.FAILED : Filter.ALL);
                if (bands != null) {
                    var aggregate = AggregateState.fromTile(
                            result.getLong("rows"), result.getLong("amounts"),
                            result.getBigDecimal("total").toBigIntegerExact(),
                            result.getObject("lo", Long.class), result.getObject("hi", Long.class));
                    bands.addSummary(tick, aggregate, null);
                }
            }
        }

        void prepare() {
            definitions.forEach((filter, windows) -> {
                folds.put(filter,
                        plans.get(filter).prepare(windows, TemporalIndex.Fold.SUFFIX, null));
                totals.put(filter, new HashMap<>());
            });
        }

        Optional<Rational> result(Feature feature) {
            return totals.get(feature.filter())
                    .computeIfAbsent(feature.window(), folds.get(feature.filter())::query)
                    .finish(feature.op());
        }
    }
}
