package io.velocity;

import static io.velocity.Velocity.Filter.ALL;
import static io.velocity.Velocity.Filter.FAILED;
import static io.velocity.Velocity.Op.AVG;
import static io.velocity.Velocity.Op.COUNT;
import static io.velocity.Velocity.Op.SUM;
import static java.math.BigInteger.ONE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import io.velocity.Velocity.Op;
import io.velocity.Velocity.Rational;
import io.velocity.Velocity.Window;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.jetbrains.jetCheck.Generator;
import org.jetbrains.jetCheck.IntDistribution;
import org.jetbrains.jetCheck.PropertyChecker;
import org.junit.jupiter.api.Test;

class VelocityTest {
    private static final Entity ACCOUNT = new Entity("alpha", "account", "17");
    private static final Entity DEVICE = new Entity("alpha", "device", "17");
    private static final Entity OTHER_TENANT = new Entity("beta", "account", "17");

    @Test
    void preservesWideSumsNonterminatingAveragesAndNulls() {
        var snapshot = List.of(
                new Event(ACCOUNT, "later", 1, "USD", -1L, false),
                new Event(ACCOUNT, "null", -2, "USD", null, true),
                new Event(ACCOUNT, "a", -1, "USD", Long.MAX_VALUE, true),
                new Event(ACCOUNT, "b", -1, "USD", Long.MAX_VALUE, true),
                new Event(ACCOUNT, "end", 2, "USD", Long.MIN_VALUE, true));
        List<Feature> features = List.of(
                query(-2, 2, ALL, COUNT), query(-2, 2, ALL, Op.COUNT_AMOUNT),
                query(-2, 2, ALL, SUM), query(-2, 2, ALL, AVG),
                query(-2, 2, ALL, Op.MIN), query(-2, 2, ALL, Op.MAX),
                query(-2, 2, FAILED, AVG), query(-2, -1, ALL, SUM),
                query(-2, -1, ALL, Op.COUNT_AMOUNT), query(2, 2, ALL, COUNT),
                query(2, 3, ALL, SUM));
        assertGolden(snapshot, features, "4", "3", "18446744073709551613",
                "18446744073709551613/3", "-1", "9223372036854775807",
                "9223372036854775807", "null", "0", "0", "-9223372036854775808");
    }

    @Test
    void keepsEntityNamespacesCurrenciesAndPredicatesDistinct() {
        var snapshot = List.of(
                new Event(ACCOUNT, "same", -1, "USD", 1L, false),
                new Event(DEVICE, "same", -1, "USD", 10L, true),
                new Event(OTHER_TENANT, "same", -1, "USD", 100L, true),
                new Event(ACCOUNT, "currency", -1, "usd", 1000L, true));
        Window span = new Window(Long.MIN_VALUE, Long.MAX_VALUE);
        var features = List.of(
                new Feature(DEVICE, "USD", FAILED, span, SUM),
                new Feature(ACCOUNT, "usd", ALL, span, SUM),
                new Feature(ACCOUNT, "USD", FAILED, span, COUNT),
                new Feature(OTHER_TENANT, "USD", ALL, span, SUM),
                new Feature(ACCOUNT, "USD", ALL, span, SUM),
                new Feature(DEVICE, "USD", FAILED, span, SUM));
        assertGolden(snapshot, features, "10", "1000", "0", "100", "1", "10");
    }

    @Test
    void signedEndpointsDoNotWrap() {
        var snapshot = List.of(
                new Event(ACCOUNT, "last", Long.MAX_VALUE - 1, "USD", 2L, false),
                new Event(ACCOUNT, "first", Long.MIN_VALUE, "USD", 1L, false));
        assertGolden(snapshot, List.of(query(Long.MIN_VALUE, Long.MAX_VALUE, ALL, SUM),
                query(Long.MIN_VALUE, Long.MIN_VALUE + 1, ALL, SUM),
                query(Long.MAX_VALUE - 1, Long.MAX_VALUE, ALL, SUM),
                query(Long.MIN_VALUE, Long.MIN_VALUE, ALL, SUM)), "3", "1", "2", "null");
        assertThrows(IllegalArgumentException.class, () -> new Window(Long.MAX_VALUE, Long.MIN_VALUE));
        assertThrows(IllegalArgumentException.class,
                () -> new Event(ACCOUNT, "end", Long.MAX_VALUE, "USD", 4L, false));
    }

    @Test
    void rejectsRepeatedContributionIdentityEvenOutsideRequestedScope() {
        var original = new Event(DEVICE, "same", 0, "GBP", null, false);
        var changed = new Event(DEVICE, "same", -1, "EUR", 1L, true);
        var features = List.of(query(0, 1, ALL, COUNT));
        for (Event second : List.of(original, changed)) {
            assertThrows(IllegalArgumentException.class,
                    () -> Velocity.evaluate(List.of(original, second), features));
        }
    }

    @Test
    void sharedEndpointsPreserveEachOfOverOneHundredOutputs() {
        long day = 86_400_000_000L;
        long slab = day * 512;
        var snapshot = List.of(
                new Event(ACCOUNT, "boundary", slab, "USD", 2L, true),
                new Event(ACCOUNT, "previous", slab - 1, "USD", -1L, false),
                new Event(ACCOUNT, "older", slab - day, "USD", 4L, false),
                new Event(ACCOUNT, "tied", slab, "USD", null, true));
        var features = new ArrayList<Feature>();
        for (long start : List.of(slab - 365 * day, slab - day, slab - 1, slab)) {
            for (long end : List.of(slab, slab + 1, slab + day)) {
                for (Filter filter : Filter.values()) {
                    for (Op op : Op.values()) {
                        features.add(query(start, end, filter, op));
                    }
                }
            }
        }
        assertEquals(144, features.size());
        assertOracle(snapshot, features);
    }

    @Test
    void sharedExecutionMatchesIndependentScan() {
        var cases = Generator.zipWith(snapshots(), requests(), TestCase::new);
        PropertyChecker.customized().withIterationCount(500)
                .forAll(cases, testCase -> {
                    assertOracle(testCase.snapshot(), testCase.features());
                    return true;
                });
    }

    private record TestCase(List<Event> snapshot, List<Feature> features) {}

    private static Generator<List<Event>> snapshots() {
        Generator<Long> amounts = Generator.frequency(6, Generator.integers(-10, 10).map(Integer::longValue),
                2, Generator.sampledFrom(Long.MIN_VALUE, Long.MAX_VALUE), 2, Generator.constant(null));
        Generator<Event> events = Generator.from(env -> new Event(
                env.generate(Generator.sampledFrom(ACCOUNT, DEVICE, OTHER_TENANT)), "slot",
                env.generate(Generator.integers(-5, 5)),
                env.generate(Generator.sampledFrom("USD", "EUR")),
                env.generate(amounts), env.generate(Generator.booleans())));
        return Generator.listsOf(IntDistribution.uniform(0, 64), events).map(rows -> {
            var named = new ArrayList<Event>();
            for (Event row : rows) {
                named.add(new Event(row.entity(), Integer.toString(named.size()), row.micros(),
                        row.currency(), row.amount(), row.failed()));
            }
            return named;
        });
    }

    private static Generator<List<Feature>> requests() {
        var ticks = Generator.integers(-5, 5);
        var windows = Generator.zipWith(ticks, ticks, (a, b) -> new Window(Math.min(a, b), Math.max(a, b)));
        Generator<Feature> features = Generator.from(env -> new Feature(
                env.generate(Generator.sampledFrom(ACCOUNT, DEVICE, OTHER_TENANT)),
                env.generate(Generator.sampledFrom("USD", "EUR")),
                env.generate(Generator.sampledFrom(Filter.values())), env.generate(windows),
                env.generate(Generator.sampledFrom(Op.values()))));
        return Generator.listsOf(IntDistribution.uniform(0, 32), features);
    }

    private static Feature query(long start, long end, Filter filter, Op op) {
        return new Feature(ACCOUNT, "USD", filter, new Window(start, end), op);
    }

    private static void assertGolden(List<Event> snapshot, List<Feature> features, String... expected) {
        var actual = assertOracle(snapshot, features).stream().map(value -> value.map(fraction ->
                fraction.denominator().equals(ONE) ? fraction.numerator().toString()
                        : fraction.numerator() + "/" + fraction.denominator()).orElse("null")).toList();
        assertEquals(List.of(expected), actual);
    }

    private static List<Optional<Rational>> assertOracle(List<Event> snapshot, List<Feature> features) {
        var actual = Velocity.evaluate(snapshot, features);
        assertEquals(features.size(), actual.size());
        for (int index = 0; index < features.size(); index++) {
            Feature feature = features.get(index);
            var expected = ScanOracle.evaluate(snapshot, feature);
            var result = actual.get(index);
            assertEquals(expected.isPresent(), result.isPresent(), feature::toString);
            if (expected.isPresent()) {
                var raw = expected.orElseThrow();
                var value = result.orElseThrow();
                assertTrue(value.denominator().signum() > 0, feature::toString);
                assertEquals(ONE, value.numerator().gcd(value.denominator()), feature::toString);
                assertEquals(raw.numerator().multiply(value.denominator()),
                        value.numerator().multiply(raw.denominator()), feature::toString);
            }
        }
        return actual;
    }
}
