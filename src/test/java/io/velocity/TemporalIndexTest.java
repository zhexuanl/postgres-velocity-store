package io.velocity;

import static io.velocity.TemporalIndex.MAX_TIME_EXCLUSIVE;
import static io.velocity.TemporalIndex.MIN_TIME;
import static io.velocity.Velocity.Filter.ALL;
import static io.velocity.Velocity.Filter.FAILED;
import static io.velocity.Velocity.Op.COUNT;
import static java.math.BigInteger.ONE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.velocity.TemporalIndex.Evaluation;
import io.velocity.TemporalIndex.Fold;
import io.velocity.TemporalIndex.Layout;
import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import io.velocity.Velocity.Op;
import io.velocity.Velocity.Window;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.jetbrains.jetCheck.Generator;
import org.jetbrains.jetCheck.IntDistribution;
import org.jetbrains.jetCheck.PropertyChecker;
import org.junit.jupiter.api.Test;

/** Compares every temporal layout and request fold with a scan of the original contributions. */
class TemporalIndexTest {
    private static final Entity GATEWAY = new Entity("tenant-a", "merchant", "1");
    private static final Entity DEVICE = new Entity("tenant-a", "device", "1");
    private static final Entity OTHER_TENANT = new Entity("tenant-b", "merchant", "1");
    private static final long DAY = 86_400_000_000L;

    @Test
    void splitsOneTerminalAcrossAdjacentBandsAndSkipsGaps() {
        var snapshot = List.of(
                event("right", 6, 25L, true),
                event("end", 8, 700L, false),
                event("left", 1, -3L, false),
                event("tie", 1, null, true),
                event("negative", -9, Long.MIN_VALUE, true),
                event("far", 365 * DAY, Long.MAX_VALUE, true),
                new Event(DEVICE, "left", 1, "USD", 90L, true),
                new Event(OTHER_TENANT, "left", 1, "USD", 91L, true),
                new Event(GATEWAY, "case", 1, "usd", 92L, true));
        var features = new ArrayList<Feature>();
        for (Window window : List.of(new Window(0, 4), new Window(4, 8), new Window(0, 8),
                new Window(1, 2), new Window(2, 6), new Window(8, 8), new Window(9, 12),
                new Window(-10, -8), new Window(-8, -1), new Window(364 * DAY, 365 * DAY + 1))) {
            addOperations(features, window);
        }
        var point = new Window(1, 2);
        for (Entity entity : List.of(DEVICE, OTHER_TENANT)) {
            features.add(new Feature(entity, "USD", ALL, point, COUNT));
        }
        features.add(new Feature(GATEWAY, "usd", FAILED, point, COUNT));
        features.add(features.getFirst());
        assertLayouts(snapshot, features, 8, 8);
        assertLayouts(List.of(), features, 8, 8);
        assertLayouts(snapshot, List.of(), 8, 8);
    }

    @Test
    void decodesCrossingTerminalOnceAcrossWindowsAndPredicates() {
        var snapshot = List.of(event("right", 6, 25L, true), event("left", 1, -3L, false),
                event("tie", 1, null, true));
        var features = List.of(feature(0, 4, ALL, COUNT), feature(4, 8, ALL, COUNT),
                feature(0, 8, FAILED, COUNT));
        for (Layout layout : List.of(Layout.FIXED, Layout.ADAPTIVE)) {
            var index = TemporalIndex.build(snapshot, 8, layout, 8);
            assertMatches(index, snapshot, features, layout);
            var metrics = index.evaluate(features, Fold.LINEAR).metrics();
            assertEquals(2, metrics.boundaryAtomsDecoded());
            assertEquals(3, metrics.boundaryEventsDecoded());
        }
    }

    @Test
    void emptyWindowsDoNotFragmentASummary() {
        var snapshot = List.of(event("left", 1, 3L, false), event("right", 6, 25L, true));
        var features = List.of(feature(0, 8, ALL, COUNT), feature(4, 4, ALL, COUNT),
                feature(5, 5, FAILED, COUNT));
        for (Layout layout : Layout.values()) {
            var index = TemporalIndex.build(snapshot, 8, layout, 8);
            assertMatches(index, snapshot, features, layout);
            for (Fold fold : Fold.values()) {
                var metrics = index.evaluate(features, fold).metrics();
                assertEquals(1, metrics.selectedSummaries());
                assertEquals(0, metrics.boundaryAtomsDecoded());
            }
        }
    }

    @Test
    void staysExactAtPersistenceBoundsAndAcrossDaysAndSlabs() {
        long slab = DAY * 512;
        var snapshot = List.of(
                event("first", MIN_TIME, Long.MAX_VALUE, true),
                event("second", MIN_TIME + 1, Long.MAX_VALUE, false),
                event("third", MIN_TIME + 2, -1L, true),
                event("last", MAX_TIME_EXCLUSIVE - 1, Long.MIN_VALUE, true),
                event("yesterday", -DAY - 1, 12L, false),
                event("day", -DAY, 3L, true),
                event("prior", slab - 1, 2L, false),
                event("slab", slab, null, true),
                event("next", slab + 1, 7L, true));
        var features = new ArrayList<Feature>();
        for (Window window : List.of(new Window(MIN_TIME, MIN_TIME + 1),
                new Window(MIN_TIME, MIN_TIME + 3), new Window(MAX_TIME_EXCLUSIVE - 1, MAX_TIME_EXCLUSIVE),
                new Window(MAX_TIME_EXCLUSIVE, MAX_TIME_EXCLUSIVE), new Window(-DAY - 1, -DAY),
                new Window(-DAY, -DAY + 1), new Window(slab - DAY, slab), new Window(slab, slab + 1),
                new Window(slab - 2, slab + 2))) {
            addOperations(features, window);
        }
        assertLayouts(snapshot, features, 366 * DAY, 1);
    }

    @Test
    void preservesDenseTiesAndManyIndependentOrCommonEndpoints() {
        var snapshot = new ArrayList<Event>();
        for (int i = 0; i < 2_048; i++) {
            long time = i < 512 ? -1 : i - 1_024;
            Long amount = i % 11 == 0 ? null : (long) i - 1_000;
            snapshot.add(event("gateway-" + i, time, amount, i % 3 == 0));
        }
        var arbitrary = new ArrayList<Feature>();
        var suffixes = new ArrayList<Feature>();
        for (int i = 0; i < 160; i++) {
            Filter filter = (i / Op.values().length) % 2 == 0 ? ALL : FAILED;
            Op op = Op.values()[i % Op.values().length];
            arbitrary.add(feature(-401 + i * 3L, 642 + i, filter, op));
            suffixes.add(feature(-401 + i * 3L, 1_024, filter, op));
        }
        arbitrary.add(feature(-1, 0, ALL, COUNT));
        arbitrary.add(feature(0, 1, ALL, COUNT));
        assertLayouts(snapshot, arbitrary, 1_024, 8);
        assertLayouts(snapshot, suffixes, 1_024, 8);
        var index = TemporalIndex.build(snapshot, 1_024, Layout.ADAPTIVE, 8);
        assertTrue(index.evaluate(arbitrary, Fold.RANGE_TREE).metrics().aggregateMerges()
                < index.evaluate(arbitrary, Fold.LINEAR).metrics().aggregateMerges());
        assertTrue(index.evaluate(suffixes, Fold.SUFFIX).metrics().aggregateMerges()
                < index.evaluate(suffixes, Fold.RANGE_TREE).metrics().aggregateMerges());
    }

    @Test
    void lateAppendPreservesPriorSnapshotAndRejectsDuplicateIdentityAtomically() {
        var original = List.of(event("original", 3, 9L, false), event("right", 7, 2L, true));
        var arrivals = List.of(event("late-old-root", -15, 11L, true),
                event("late-same-root", 1, null, true), event("tie", 3, -11L, true),
                new Event(DEVICE, "original", 3, "USD", 1L, false));
        var complete = new ArrayList<>(original);
        complete.addAll(arrivals);
        var features = new ArrayList<Feature>();
        for (Window window : List.of(new Window(-16, -8), new Window(0, 2), new Window(2, 7),
                new Window(-16, 8))) {
            addOperations(features, window);
        }
        features.add(new Feature(DEVICE, "USD", ALL, new Window(0, 8), COUNT));
        var conflict = new Event(GATEWAY, "original", -16, "EUR", 4L, true);
        for (Layout layout : Layout.values()) {
            var before = TemporalIndex.build(original, 8, layout, 1);
            var after = before.append(arrivals);
            assertMatches(after, complete, features, layout);
            assertThrows(IllegalArgumentException.class, () -> before.append(List.of(event("new", 2, 1L, true), conflict)));
            assertThrows(IllegalArgumentException.class, () -> before.append(List.of(arrivals.getFirst(), arrivals.getFirst())));
            assertThrows(IllegalArgumentException.class, () -> TemporalIndex.build(List.of(original.getFirst(), conflict), 8, layout, 1));
            assertMatches(before, original, features, layout);
            assertMatches(before.append(arrivals.subList(0, 2)).append(arrivals.subList(2, 4)), complete, features, layout);
        }
    }

    @Test
    void mergesLateDeltaWithSummariesAndExactBoundaryAtoms() {
        var base = List.of(event("left", 1, 1L, false), event("middle", 6, 2L, false),
                event("edge", 9, Long.MAX_VALUE, true), event("outside", 11, 100L, false),
                new Event(DEVICE, "base", 2, "EUR", 1L, true));
        var delta = List.of(event("late", -1, 3L, true), event("tie", 9, Long.MAX_VALUE, true),
                event("same-summary", 7, -4L, true), event("end", 10, 5L, true),
                event("null", 2, null, false), new Event(OTHER_TENANT, "unrequested", 3, "USD", 1L, false));
        var complete = new ArrayList<>(base);
        complete.addAll(delta);
        var features = new ArrayList<Feature>();
        for (Window window : List.of(new Window(-2, 0), new Window(0, 8), new Window(8, 10),
                new Window(9, 10), new Window(-2, 10))) {
            addOperations(features, window);
        }
        var baseConflict = new Event(DEVICE, "base", -20, "usd", 7L, false);
        var repeated = new Event(OTHER_TENANT, "unused", 30, "EUR", 9L, true);
        for (Layout layout : Layout.values()) {
            var index = TemporalIndex.build(base, 8, layout, 8);
            assertEveryFold(complete, features, layout, fold -> {
                var evaluated = index.evaluate(features, fold, delta);
                assertEquals(delta.size(), evaluated.metrics().deltaEventsVisited());
                return evaluated;
            });
            for (Fold fold : Fold.values()) {
                assertThrows(IllegalArgumentException.class, () -> index.evaluate(features, fold, List.of(baseConflict)));
                assertThrows(IllegalArgumentException.class, () -> index.evaluate(features, fold, List.of(repeated, repeated)));
            }
            assertMatches(index, base, features, layout);
        }
    }

    @Test
    void rejectsOutOfRangeTimesAndInvalidTileWidths() {
        for (Layout layout : Layout.values()) {
            for (long width : List.of(0L, -1L, 366 * DAY + 1, Long.MAX_VALUE)) {
                assertThrows(IllegalArgumentException.class, () -> TemporalIndex.build(List.of(), width, layout, 1));
            }
            for (long micros : List.of(MIN_TIME - 1, MAX_TIME_EXCLUSIVE, Long.MIN_VALUE)) {
                var outside = event("outside", micros, 1L, false);
                assertThrows(IllegalArgumentException.class, () -> TemporalIndex.build(List.of(outside), 8, layout, 1));
                assertThrows(IllegalArgumentException.class, () -> TemporalIndex.build(List.of(), 8, layout, 1).append(List.of(outside)));
            }
            var index = TemporalIndex.build(List.of(), 8, layout, 1);
            for (Fold fold : Fold.values()) {
                assertThrows(IllegalArgumentException.class,
                        () -> index.evaluate(List.of(feature(MIN_TIME - 1, MIN_TIME, ALL, COUNT)), fold));
                assertThrows(IllegalArgumentException.class,
                        () -> index.evaluate(List.of(feature(MAX_TIME_EXCLUSIVE, MAX_TIME_EXCLUSIVE + 1, ALL, COUNT)), fold));
            }
        }
    }

    @Test
    void everyLayoutAndFoldMatchesIndependentOracleWithLateBatches() {
        var scopes = Generator.sampledFrom(GATEWAY, DEVICE, OTHER_TENANT);
        var currencies = Generator.sampledFrom("USD", "EUR", "usd");
        var ticks = Generator.integers(-24, 24);
        Generator<Long> amounts = Generator.frequency(6, Generator.integers(-10, 10).map(Integer::longValue),
                2, Generator.sampledFrom(Long.MIN_VALUE, Long.MAX_VALUE), 2, Generator.constant(null));
        var events = Generator.from(env -> new Event(env.generate(scopes), "unassigned", env.generate(ticks),
                env.generate(currencies), env.generate(amounts), env.generate(Generator.booleans())));
        var features = Generator.from(env -> {
            int first = env.generate(ticks);
            int second = env.generate(ticks);
            return new Feature(env.generate(scopes), env.generate(currencies),
                    env.generate(Generator.sampledFrom(Filter.values())),
                    new Window(Math.min(first, second), Math.max(first, second)),
                    env.generate(Generator.sampledFrom(Op.values())));
        });
        var cases = Generator.from(env -> new TestCase(env.generate(Generator.listsOf(IntDistribution.uniform(0, 48), events)),
                env.generate(Generator.listsOf(IntDistribution.uniform(0, 28), features)),
                env.generate(Generator.integers(1, 15)), env.generate(Generator.integers(1, 6))));
        PropertyChecker.customized().withIterationCount(250).forAll(cases, sample -> {
            var snapshot = new ArrayList<Event>();
            for (Event event : sample.events()) {
                snapshot.add(new Event(event.entity(), Integer.toString(snapshot.size()), event.micros(),
                        event.currency(), event.amount(), event.failed()));
            }
            int split = snapshot.size() / 2;
            assertLayouts(snapshot, sample.features(), sample.width(), sample.threshold());
            for (Layout layout : Layout.values()) {
                var index = TemporalIndex.build(snapshot.subList(0, split), sample.width(), layout, sample.threshold());
                var delta = snapshot.subList(split, snapshot.size());
                assertMatches(index.append(delta), snapshot, sample.features(), layout);
                assertEveryFold(snapshot, sample.features(), layout, fold -> index.evaluate(sample.features(), fold, delta));
            }
            return true;
        });
    }

    private record TestCase(List<Event> events, List<Feature> features, int width, int threshold) {}

    private static void assertLayouts(List<Event> snapshot, List<Feature> features, long width, int threshold) {
        for (Layout layout : Layout.values()) {
            assertMatches(TemporalIndex.build(snapshot, width, layout, threshold), snapshot, features, layout);
        }
    }

    private static void assertMatches(TemporalIndex index, List<Event> snapshot, List<Feature> features, Layout layout) {
        assertEveryFold(snapshot, features, layout, fold -> index.evaluate(features, fold));
    }

    private static void assertEveryFold(List<Event> snapshot, List<Feature> features, Layout layout,
                                        Function<Fold, Evaluation> evaluate) {
        var expected = features.stream().map(feature -> ScanOracle.evaluate(snapshot, feature)).toList();
        for (Fold fold : Fold.values()) {
            var actual = evaluate.apply(fold).values();
            assertEquals(expected.size(), actual.size());
            for (int i = 0; i < expected.size(); i++) {
                String context = layout + "/" + fold + " " + features.get(i);
                var reference = expected.get(i);
                var result = actual.get(i);
                assertEquals(reference.isPresent(), result.isPresent(), context);
                if (reference.isPresent()) {
                    var exact = reference.orElseThrow();
                    var value = result.orElseThrow();
                    assertTrue(value.denominator().signum() > 0, context);
                    assertEquals(ONE, value.numerator().gcd(value.denominator()), context);
                    assertEquals(exact.numerator().multiply(value.denominator()),
                            value.numerator().multiply(exact.denominator()), context);
                }
            }
        }
    }

    private static void addOperations(List<Feature> features, Window window) {
        for (Filter filter : Filter.values()) {
            for (Op op : Op.values()) {
                features.add(new Feature(GATEWAY, "USD", filter, window, op));
            }
        }
    }

    private static Feature feature(long start, long end, Filter filter, Op op) {
        return new Feature(GATEWAY, "USD", filter, new Window(start, end), op);
    }

    private static Event event(String id, long micros, Long amount, boolean failed) {
        return new Event(GATEWAY, id, micros, "USD", amount, failed);
    }
}
