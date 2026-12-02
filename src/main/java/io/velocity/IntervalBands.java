package io.velocity;

import io.velocity.Velocity.Op;
import io.velocity.Velocity.Rational;
import io.velocity.Velocity.Window;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** Request-local disjoint intervals for a single entity, currency and predicate. */
final class IntervalBands {
    private final NavigableMap<Long, AggregateState> bands = new TreeMap<>();
    private final Map<Window, AggregateState> totals = new HashMap<>();

    IntervalBands(Set<Window> windows) {
        // An endpoint belongs to the interval starting there. Its net change takes effect first.
        NavigableMap<Long, Integer> changes = new TreeMap<>();
        for (Window window : windows) {
            if (window.start() != window.end()) {
                changes.merge(window.start(), 1, Integer::sum);
                changes.merge(window.end(), -1, Integer::sum);
            }
        }
        int active = 0;
        for (var change : changes.entrySet()) {
            active += change.getValue();
            bands.put(change.getKey(), active > 0 ? new AggregateState() : null);
        }
    }

    void add(long micros, Long amount) {
        var band = bands.floorEntry(micros);
        if (band != null && band.getValue() != null) {
            band.getValue().add(amount);
        }
    }

    Optional<Rational> result(Window window, Op op) {
        return totals.computeIfAbsent(window, range -> linear(range, null)).finish(op);
    }

    List<Window> coveredRanges() {
        List<Window> ranges = new ArrayList<>();
        Long start = null;
        for (var band : bands.entrySet()) {
            if (band.getValue() != null && start == null) {
                start = band.getKey();
            }
            if (band.getValue() == null && start != null) {
                ranges.add(new Window(start, band.getKey()));
                start = null;
            }
        }
        return ranges;
    }

    List<Window> elementaryRanges() {
        List<Window> ranges = new ArrayList<>();
        Map.Entry<Long, AggregateState> previous = null;
        for (var endpoint : bands.entrySet()) {
            if (previous != null && previous.getValue() != null) {
                ranges.add(new Window(previous.getKey(), endpoint.getKey()));
            }
            previous = endpoint;
        }
        return ranges;
    }

    boolean intersects(long start, long end) {
        var band = bands.floorEntry(start);
        if (band != null && band.getValue() != null) {
            return true;
        }
        var next = bands.higherEntry(start);
        return next != null && next.getKey() < end;
    }

    boolean contains(long start, long end) {
        var band = bands.floorEntry(start);
        return band != null && band.getValue() != null && end <= bands.higherKey(start);
    }

    void addSummary(long start, AggregateState summary, TemporalIndex.Counters counters) {
        var band = bands.floorEntry(start);
        if (band != null && band.getValue() != null) {
            merge(band.getValue(), summary, counters);
        }
    }

    AggregateState linear(Window window, TemporalIndex.Counters counters) {
        AggregateState state = new AggregateState();
        for (AggregateState band : bands.subMap(window.start(), true, window.end(), false).values()) {
            merge(state, band, counters);
        }
        return state;
    }

    @FunctionalInterface
    interface Fold {
        AggregateState query(Window window);
    }

    Fold prepare(Set<Window> windows, TemporalIndex.Fold strategy, TemporalIndex.Counters counters) {
        if (strategy == TemporalIndex.Fold.LINEAR || bands.isEmpty()) {
            return window -> linear(window, counters);
        }
        long[] endpoints = bands.navigableKeySet().stream().mapToLong(Long::longValue).toArray();
        AggregateState[] states = bands.values().toArray(AggregateState[]::new);
        if (strategy == TemporalIndex.Fold.SUFFIX && windows.stream()
                .filter(window -> window.start() != window.end()).map(Window::end).distinct().count() == 1) {
            int endIndex = endpoints.length - 1;
            AggregateState[] suffix = new AggregateState[endIndex + 1];
            suffix[endIndex] = new AggregateState();
            for (int i = endIndex - 1; i >= 0; i--) {
                suffix[i] = new AggregateState();
                merge(suffix[i], states[i], counters);
                merge(suffix[i], suffix[i + 1], counters);
            }
            return window -> window.start() == window.end()
                    ? new AggregateState() : suffix[Arrays.binarySearch(endpoints, window.start())];
        }
        int count = endpoints.length;
        AggregateState[] tree = new AggregateState[Math.multiplyExact(2, count)];
        System.arraycopy(states, 0, tree, count, count);
        for (int i = count - 1; i > 0; i--) {
            tree[i] = new AggregateState();
            merge(tree[i], tree[2 * i], counters);
            merge(tree[i], tree[2 * i + 1], counters);
        }
        return window -> {
            AggregateState state = new AggregateState();
            if (window.start() == window.end()) {
                return state;
            }
            int left = count + Arrays.binarySearch(endpoints, window.start());
            int right = count + Arrays.binarySearch(endpoints, window.end());
            while (left < right) {
                if ((left & 1) == 1) {
                    merge(state, tree[left++], counters);
                }
                if ((right & 1) == 1) {
                    merge(state, tree[--right], counters);
                }
                left /= 2;
                right /= 2;
            }
            return state;
        };
    }

    private static void merge(AggregateState into, AggregateState from, TemporalIndex.Counters counters) {
        if (from != null) {
            into.merge(from);
            if (counters != null) {
                counters.merges++;
            }
        }
    }
}
