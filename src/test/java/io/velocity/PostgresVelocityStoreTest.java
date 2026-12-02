package io.velocity;

import static io.velocity.Velocity.Filter.ALL;
import static io.velocity.Velocity.Filter.FAILED;
import static io.velocity.Velocity.Op.AVG;
import static io.velocity.Velocity.Op.COUNT;
import static io.velocity.Velocity.Op.COUNT_AMOUNT;
import static io.velocity.Velocity.Op.MAX;
import static io.velocity.Velocity.Op.MIN;
import static io.velocity.Velocity.Op.SUM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import io.velocity.Velocity.Op;
import io.velocity.Velocity.Rational;
import io.velocity.Velocity.Window;
import java.io.Serial;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/** Exercises durable receipt and snapshot invariants against a disposable PostgreSQL database. */
class PostgresVelocityStoreTest {
    private static final long MINUTE = 60_000_000L;
    private static final int TIMEOUT_SECONDS = 10;

    private String url;
    private Entity account;
    private PGSimpleDataSource source;

    @BeforeEach
    void initialize() throws SQLException {
        url = System.getenv("VELOCITY_JDBC_URL");
        assumeTrue(url != null && !url.isBlank(),
                "Set VELOCITY_JDBC_URL to a disposable PostgreSQL database");
        account = new Entity("test-" + UUID.randomUUID(), "account", "17");
        source = dataSource("velocity-tests");
        store(32, 128).initialize();
    }

    @Test
    void matchesScanAcrossCompactionLateArrivalAndNewClient() throws SQLException {
        var store = store(32, 128);
        var device = new Entity(account.tenant(), "device", account.id());
        var otherTenant = new Entity(account.tenant() + "-other", account.type(), account.id());
        var snapshot = new ArrayList<>(List.of(
                event("shared", -MINUTE, Long.MAX_VALUE, true),
                event("negative-neighbor", -MINUTE - 1, Long.MIN_VALUE, false),
                event("negative-residue", -1, Long.MAX_VALUE, true),
                event("same-tick", -1, null, true),
                event("zero", 0, null, true),
                event("one", 1, -1L, false),
                event("clip-right", 9, 42L, true),
                event("positive-boundary", MINUTE, 3L, false),
                event("complete-tile", 2 * MINUTE, 7L, true),
                event("exclusive-end", 3 * MINUTE, 99L, false),
                new Event(account, "case-sensitive", 0, "usd", 123L, true),
                new Event(account, "another-currency", -1, "EUR", 9L, true)));
        int initialSize = snapshot.size();
        assertEquals(LongStream.rangeClosed(1, initialSize).boxed().toList(),
                store.append(snapshot));
        var deviceEvent = new Event(device, "shared", -MINUTE, "USD", 999L, true);
        var otherEvent = new Event(otherTenant, "shared", -MINUTE, "USD", 9999L, true);
        assertEquals(List.of(1L), store.append(List.of(deviceEvent)));
        assertEquals(List.of(1L), store.append(List.of(otherEvent)));
        snapshot.addAll(List.of(deviceEvent, otherEvent));

        var requests = List.of(
                feature(-2 * MINUTE, 3 * MINUTE, ALL, COUNT),
                feature(-MINUTE, 2, ALL, SUM),
                feature(-MINUTE, 2, ALL, AVG),
                feature(-MINUTE, 0, FAILED, COUNT_AMOUNT),
                feature(-1, 0, FAILED, MIN),
                feature(0, 1, ALL, COUNT),
                feature(0, 1, ALL, COUNT_AMOUNT),
                feature(0, 1, FAILED, MAX),
                feature(1, 9, ALL, SUM),
                feature(9, 9, ALL, COUNT),
                feature(1, 9, ALL, SUM),
                new Feature(account, "usd", FAILED, new Window(0, MINUTE), SUM),
                new Feature(account, "EUR", ALL, new Window(-MINUTE, 0), SUM),
                new Feature(account, "GBP", ALL, new Window(-MINUTE, 0), COUNT));
        assertMatches(store, snapshot, requests);
        assertEquals(initialSize, store.compact(account));
        assertEquals(initialSize, store.compact(account));
        assertMatches(store, snapshot, requests);

        var late = event("late", -MINUTE + 1, -19L, true);
        assertEquals(List.of((long) initialSize + 1), store.append(List.of(late)));
        snapshot.add(late);
        assertMatches(store, snapshot, requests);
        assertEquals(initialSize + 1, store.compact(account));

        var reopened = new PostgresVelocityStore(dataSource("velocity-reopened"), 32, 128);
        reopened.initialize();
        assertMatches(reopened, snapshot, requests);
        assertEquals(List.of((long) initialSize + 1, 1L),
                reopened.append(List.of(late, snapshot.getFirst())));
        for (Entity entity : List.of(device, otherTenant)) {
            assertMatches(reopened, snapshot,
                    List.of(new Feature(entity, "USD", ALL, new Window(-MINUTE, 0), SUM)));
        }
    }

    @Test
    void rejectsConflictingBatchesAndOverlayOverflowWithoutConsumingSequence() throws SQLException {
        var store = store(2, 16);
        var first = event("first", -1, null, true);
        var next = event("next", 0, 10L, false);
        var overflow = event("overflow", 1, 11L, false);
        var requests = List.of(feature(-MINUTE, MINUTE, ALL, COUNT));
        assertEquals(List.of(1L), store.append(List.of(first)));
        assertThrows(IllegalArgumentException.class, () -> store.append(List.of(next, next)));
        assertThrows(IllegalArgumentException.class,
                () -> store.append(List.of(next, event("first", -1, 0L, true))));
        assertThrows(IllegalArgumentException.class,
                () -> store.append(List.of(next, event("bad\0id", 1, null, false))));
        var foreign = new Entity(account.tenant(), "device", account.id());
        var foreignEvent = new Event(foreign, "next", 0, "USD", 10L, false);
        var foreignFeature = new Feature(foreign, "USD", ALL, new Window(-MINUTE, MINUTE), COUNT);
        assertThrows(IllegalArgumentException.class,
                () -> store.append(List.of(next, foreignEvent)));
        assertThrows(IllegalArgumentException.class,
                () -> store.evaluate(List.of(requests.getFirst(), foreignFeature)));
        assertEquals("54000", assertThrows(SQLException.class,
                () -> store.append(List.of(next, overflow))).getSQLState());
        assertMatches(store, List.of(first), requests);

        assertEquals(List.of(1L, 2L), store.append(List.of(first, next)));
        assertEquals(List.of(2L, 1L), store.append(List.of(next, first)));
        assertThrows(IllegalArgumentException.class,
                () -> store.append(List.of(overflow, event("first", -1, 0L, true))));
        assertEquals("54000", assertThrows(SQLException.class,
                () -> store.append(List.of(overflow))).getSQLState());
        assertEquals(2L, store.compact(account));
        assertEquals(List.of(3L), store.append(List.of(overflow)));
        assertMatches(store, List.of(first, next, overflow), requests);
    }

    @Test
    void readBudgetCountsOnlyRowsMatchingRequestedWindowsAndPredicates() throws SQLException {
        var store = store(8, 1);
        var snapshot = List.of(event("failure", 0, 3L, true),
                event("success-one", 0, 7L, false), event("success-two", 0, 11L, false),
                event("outside", MINUTE, 13L, true),
                new Event(account, "empty-scope", 0, "EUR", 19L, true));
        var empty = new Feature(account, "EUR", FAILED, new Window(0, 0), COUNT);
        var fullMinute = List.of(feature(0, MINUTE, FAILED, SUM), empty);
        var clipped = List.of(feature(0, 1, FAILED, SUM), empty);
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), store.append(snapshot));
        assertMatches(store, snapshot, fullMinute);
        assertMatches(store, snapshot, clipped);
        assertEquals(5L, store.compact(account));
        assertMatches(store, snapshot, fullMinute);
        assertMatches(store, snapshot, clipped);
    }

    @Test
    void replayWaitsOnTheSameHeadAndReceivesOneSequence() throws Exception {
        var store = store(1, 16);
        var initial = event("initial", 0, 1L, false);
        var pending = event("pending", 1, 2L, false);
        assertEquals(List.of(1L), store.append(List.of(initial)));
        assertEquals(1L, store.compact(account));

        String firstWriter = "first-" + account.tenant();
        String secondWriter = "second-" + account.tenant();
        var firstStore = new PostgresVelocityStore(dataSource(firstWriter), 1, 16);
        var secondStore = new PostgresVelocityStore(dataSource(secondWriter), 1, 16);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
             var holder = source.getConnection(); var observer = source.getConnection()) {
            lockHead(holder);
            var first = threads.submit(() -> firstStore.append(List.of(pending)));
            awaitBlocked(observer, firstWriter, "velocity.entity_head");
            var second = threads.submit(() -> secondStore.append(List.of(pending)));
            awaitBlocked(observer, secondWriter, "velocity.entity_head");
            var another = new Entity(account.tenant(), account.type(), "other");
            var separate = new Event(another, "pending", 1, "USD", 3L, false);
            assertEquals(List.of(1L), store.append(List.of(separate)));
            holder.commit();
            assertEquals(List.of(2L), first.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(List.of(2L), second.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
        assertMatches(store, List.of(initial, pending), List.of(feature(0, MINUTE, ALL, SUM)));
        assertEquals(2L, store.compact(account));
    }

    @Test
    void timedOutAppendLeavesHeadAndReceiptAvailableForRetry() throws SQLException {
        var bounded = dataSource("velocity-lock-timeout");
        bounded.setSocketTimeout(5);
        var store = new PostgresVelocityStore(bounded, 2, 16, 3, 1);
        var first = event("first", 0, 5L, false);
        var pending = event("pending", 1, 7L, false);
        var request = List.of(feature(0, MINUTE, ALL, SUM));
        assertEquals(List.of(1L), store.append(List.of(first)));

        try (var holder = source.getConnection()) {
            lockHead(holder);
            var timeout = assertThrows(SQLException.class, () -> store.append(List.of(pending)));
            assertEquals("55P03", timeout.getSQLState());
            assertMatches(store, List.of(first), request);
            holder.commit();
        }
        assertEquals(List.of(2L), store.append(List.of(pending)));
        assertEquals(List.of(2L), store.append(List.of(pending)));
        assertMatches(store, List.of(first, pending), request);
    }

    @Test
    void rollsBackTileUpsertWhenCompactionCannotAdvanceTheCutoff() throws SQLException {
        var store = store(2, 16);
        var initial = event("initial", 2, 5L, false);
        var late = event("late", 1, 7L, false);
        var request = List.of(feature(0, MINUTE, ALL, SUM));
        assertEquals(List.of(1L), store.append(List.of(initial)));
        assertEquals(1L, store.compact(account));
        assertEquals(List.of(2L), store.append(List.of(late)));
        var before = new PublishedTile(1L, 1L, BigDecimal.valueOf(5L));
        assertEquals(before, publishedTile());

        var failing = new PostgresVelocityStore(missingCutoffUpdate(), 2, 16);
        var error = assertThrows(SQLException.class, () -> failing.compact(account));
        assertEquals("XX000", error.getSQLState());
        assertEquals(before, publishedTile());
        assertMatches(store, List.of(initial, late), request);

        assertEquals(2L, store.compact(account));
        assertEquals(2L, store.compact(account));
        assertEquals(new PublishedTile(2L, 2L, BigDecimal.valueOf(12L)), publishedTile());
        assertMatches(store(2, 1), List.of(initial, late), request);
    }

    @Test
    void readsCoveredTileAndLateOverlayWhilePublicationWaits() throws Exception {
        var store = store(2, 16);
        var oneRowBudget = store(2, 1);
        var initial = event("initial", 2, 5L, false);
        var late = event("late", 1, 7L, false);
        var fullMinute = List.of(feature(0, MINUTE, ALL, SUM));
        var clipped = List.of(feature(0, 3, ALL, SUM));
        assertEquals(List.of(1L, 2L), store.append(List.of(initial, late)));
        assertEquals("54000", assertThrows(SQLException.class,
                () -> oneRowBudget.evaluate(fullMinute)).getSQLState());
        assertEquals(2L, store.compact(account));
        assertMatches(oneRowBudget, List.of(initial, late), fullMinute);
        assertEquals("54000", assertThrows(SQLException.class,
                () -> oneRowBudget.evaluate(clipped)).getSQLState());

        var later = event("even-earlier", 0, 9L, false);
        var committed = List.of(initial, late, later);
        assertEquals(List.of(3L), store.append(List.of(later)));
        String publisher = "publisher-" + account.tenant();
        var compacting = new PostgresVelocityStore(dataSource(publisher), 2, 16);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
             var holder = source.getConnection(); var observer = source.getConnection()) {
            holder.setAutoCommit(false);
            lockRow(holder, """
                    SELECT tile_start FROM velocity.tile
                    WHERE tenant = ? AND entity_type = ? AND entity_id = ?
                      AND currency = 'USD' AND tile_start = 0 AND NOT failed_only FOR UPDATE
                    """);
            var publication = threads.submit(() -> compacting.compact(account));
            awaitBlocked(observer, publisher, "velocity.tile");
            assertMatches(store, committed, fullMinute);
            assertEquals("54000", assertThrows(SQLException.class,
                    () -> oneRowBudget.evaluate(fullMinute)).getSQLState());
            holder.commit();
            assertEquals(3L, publication.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
        assertMatches(oneRowBudget, committed, fullMinute);
        assertMatches(store, committed, clipped);
    }

    private PGSimpleDataSource missingCutoffUpdate() {
        return new PGSimpleDataSource() {
            @Serial
            private static final long serialVersionUID = 1L;

            @Override
            public Connection getConnection() throws SQLException {
                Connection real = source.getConnection();
                return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                        new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                            if (method.getName().equals("prepareStatement")
                                    && args[0] instanceof String sql
                                    && sql.stripLeading().startsWith(
                                            "UPDATE velocity.entity_head SET covered_seq")) {
                                args[0] = sql + " AND FALSE";
                            }
                            try {
                                return method.invoke(real, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        };
    }

    private record PublishedTile(long covered, long rows, BigDecimal total) {}

    private PublishedTile publishedTile() throws SQLException {
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement("""
                SELECT h.covered_seq, t.rows, t.total
                FROM velocity.entity_head h JOIN velocity.tile t
                    USING (tenant, entity_type, entity_id)
                WHERE tenant = ? AND entity_type = ? AND entity_id = ?
                    AND t.currency = 'USD' AND t.tile_start = 0 AND NOT t.failed_only
                """)) {
            statement.setString(1, account.tenant());
            statement.setString(2, account.type());
            statement.setString(3, account.id());
            try (var row = statement.executeQuery()) {
                assertTrue(row.next(), "The tile must exist");
                return new PublishedTile(row.getLong(1), row.getLong(2), row.getBigDecimal(3));
            }
        }
    }

    private PGSimpleDataSource dataSource(String applicationName) {
        var configured = new PGSimpleDataSource();
        configured.setURL(url);
        String user = System.getenv("VELOCITY_JDBC_USER");
        if (user != null) {
            configured.setUser(user);
        }
        String password = System.getenv("VELOCITY_JDBC_PASSWORD");
        if (password != null) {
            configured.setPassword(password);
        }
        configured.setApplicationName(applicationName);
        configured.setConnectTimeout(TIMEOUT_SECONDS);
        configured.setSocketTimeout(3 * TIMEOUT_SECONDS);
        return configured;
    }

    private PostgresVelocityStore store(int overlayRows, int readRows) {
        return new PostgresVelocityStore(source, overlayRows, readRows);
    }

    private Event event(String id, long micros, Long amount, boolean failed) {
        return new Event(account, id, micros, "USD", amount, failed);
    }

    private Feature feature(long start, long end, Filter filter, Op op) {
        return new Feature(account, "USD", filter, new Window(start, end), op);
    }

    private static void assertMatches(PostgresVelocityStore store, List<Event> snapshot,
            List<Feature> features) throws SQLException {
        var actual = store.evaluate(features);
        assertEquals(features.size(), actual.size());
        for (int i = 0; i < features.size(); i++) {
            Feature feature = features.get(i);
            var expected = ScanOracle.evaluate(snapshot, feature)
                    .map(value -> new Rational(value.numerator(), value.denominator()));
            assertEquals(expected, actual.get(i), feature::toString);
        }
    }

    private void lockHead(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        lockRow(connection, """
                SELECT last_seq FROM velocity.entity_head
                WHERE tenant = ? AND entity_type = ? AND entity_id = ? FOR UPDATE
                """);
    }

    private void lockRow(Connection connection, String sql) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statement.setString(1, account.tenant());
            statement.setString(2, account.type());
            statement.setString(3, account.id());
            try (var row = statement.executeQuery()) {
                assertTrue(row.next(), "The lock target must exist");
            }
        }
    }

    private static void awaitBlocked(Connection observer, String applicationName, String relation)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(TIMEOUT_SECONDS).toNanos();
        try (var statement = observer.prepareStatement("""
                SELECT EXISTS (
                    SELECT FROM pg_stat_activity
                    WHERE application_name = ? AND strpos(query, ?) > 0
                      AND cardinality(pg_blocking_pids(pid)) > 0
                )
                """)) {
            statement.setString(1, applicationName);
            statement.setString(2, relation);
            while (System.nanoTime() < deadline) {
                try (var row = statement.executeQuery()) {
                    row.next();
                    if (row.getBoolean(1)) {
                        return;
                    }
                }
                Thread.sleep(10);
            }
        }
        fail(applicationName + " did not wait on " + relation);
    }
}
