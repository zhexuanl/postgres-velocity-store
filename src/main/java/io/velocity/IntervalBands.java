package io.velocity;

import io.velocity.Velocity.Op;
import io.velocity.Velocity.Rational;
import io.velocity.Velocity.Window;

import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** Request-local disjoint intervals for a single entity, currency and predicate. */
final class IntervalBands {
    private final NavigableMap<Long, State> bands = new TreeMap<>();
    private final Map<Window, State> totals = new HashMap<>();

    IntervalBands(Set<Window> windows) {
        // An endpoint belongs to the interval starting there. Its net change takes effect first.
        NavigableMap<Long, Integer> changes = new TreeMap<>();
        for (Window window : windows) {
            changes.merge(window.start(), 1, Integer::sum);
            changes.merge(window.end(), -1, Integer::sum);
        }
        int active = 0;
        for (var change : changes.entrySet()) {
            active += change.getValue();
            bands.put(change.getKey(), active > 0 ? new State() : null);
        }
    }

    void add(long micros, Long amount) {
        var band = bands.floorEntry(micros);
        if (band != null && band.getValue() != null) {
            band.getValue().add(amount);
        }
    }

    Optional<Rational> result(Window window, Op op) {
        State total = totals.computeIfAbsent(window, range -> {
            State state = new State();
            for (State band : bands.subMap(range.start(), true, range.end(), false).values()) {
                state.merge(band);
            }
            return state;
        });
        return total.finish(op);
    }

    private static final class State {
        private long rows;
        private long amounts;
        private BigInteger sum = BigInteger.ZERO;
        private long min = Long.MAX_VALUE;
        private long max = Long.MIN_VALUE;

        void add(Long amount) {
            rows++;
            if (amount != null) {
                amounts++;
                sum = sum.add(BigInteger.valueOf(amount));
                min = Math.min(min, amount);
                max = Math.max(max, amount);
            }
        }

        void merge(State other) {
            rows += other.rows;
            amounts += other.amounts;
            sum = sum.add(other.sum);
            min = Math.min(min, other.min);
            max = Math.max(max, other.max);
        }

        Optional<Rational> finish(Op op) {
            if (amounts == 0 && op != Op.COUNT && op != Op.COUNT_AMOUNT) {
                return Optional.empty();
            }
            BigInteger numerator = switch (op) {
                case COUNT -> BigInteger.valueOf(rows);
                case COUNT_AMOUNT -> BigInteger.valueOf(amounts);
                case SUM, AVG -> sum;
                case MIN -> BigInteger.valueOf(min);
                case MAX -> BigInteger.valueOf(max);
            };
            BigInteger denominator = op == Op.AVG ? BigInteger.valueOf(amounts) : BigInteger.ONE;
            return Optional.of(new Rational(numerator, denominator));
        }
    }
}
