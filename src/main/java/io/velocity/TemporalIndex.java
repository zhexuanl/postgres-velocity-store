package io.velocity;

import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import io.velocity.Velocity.Rational;
import io.velocity.Velocity.Window;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** Immutable experimental cover over one complete logical snapshot. */
public final class TemporalIndex {
    public static final long MIN_TIME = -62_135_596_800_000_000L;
    public static final long MAX_TIME_EXCLUSIVE = 253_402_300_800_000_000L;
    public static final long MAX_TILE_WIDTH = 366 * 86_400_000_000L;

    /** Selects one summary per occupied root or a sparse hierarchy within each root. */
    public enum Layout { FIXED, ADAPTIVE }

    /** Selects request-local evaluation over disjoint bands. */
    public enum Fold { LINEAR, RANGE_TREE, SUFFIX }

    /**
     * Work performed by the query. Boundary events count contributions represented
     * by decoded timestamp atoms, including atoms outside the requested ranges.
     * Delta events visited includes validation of entries outside requested scopes.
     */
    public record Metrics(long directorySeeks, long candidateLookups, long selectedSummaries,
                          long boundaryAtomsDecoded, long boundaryEventsDecoded, long deltaEventsVisited,
                          long aggregateMerges) {}

    /** Counts the internal representation and the byte width of a flat numeric encoding. */
    public record Representation(long tiles, long atoms, long encodedBytes) {}

    /** Exact scalar outputs in request order with query work counters. */
    public record Evaluation(List<Optional<Rational>> values, Metrics metrics) {}

    private record Key(Entity entity, String currency) {}
    private record Identity(Entity entity, String eventId) {}
    private record Tick(long time, StatePair state) {}
    private record Node(long start, long end, StatePair state, Node left, Node right, List<Tick> ticks) {}
    private record IndexedFeature(int position, Feature feature) {}

    private static final class StatePair {
        private final AggregateState all = new AggregateState();
        private final AggregateState failed = new AggregateState();

        AggregateState get(Filter filter) {
            return filter == Filter.ALL ? all : failed;
        }

        void merge(StatePair other) {
            all.merge(other.all);
            failed.merge(other.failed);
        }

        long encodedBytes() {
            return (long) all.encodedBytes() + failed.encodedBytes();
        }
    }

    static final class Counters {
        long directorySeeks;
        long candidates;
        long summaries;
        long boundaryAtoms;
        long boundaryEvents;
        long deltaEvents;
        long merges;

        Metrics snapshot() {
            return new Metrics(directorySeeks, candidates, summaries, boundaryAtoms, boundaryEvents, deltaEvents, merges);
        }
    }

    private final long tileWidth;
    private final Layout layout;
    private final int maxLeafTimestamps;
    private final Map<Key, NavigableMap<Long, Node>> roots;
    private final Set<Identity> identities;

    private TemporalIndex(long tileWidth, Layout layout, int maxLeafTimestamps,
                          Map<Key, NavigableMap<Long, Node>> roots, Set<Identity> identities) {
        this.tileWidth = tileWidth;
        this.layout = layout;
        this.maxLeafTimestamps = maxLeafTimestamps;
        this.roots = roots;
        this.identities = identities;
    }

    /**
     * Builds a sparse layout from complete, duplicate-free committed contributions.
     *
     * @param snapshot contributions in arbitrary event-time order
     * @param tileWidthMicros root tile width from one microsecond to 366 days
     * @param layout fixed or adaptive layout
     * @param maxLeafTimestamps maximum distinct tick count per adaptive terminal
     * @return immutable index over the supplied logical snapshot
     */
    public static TemporalIndex build(List<Event> snapshot, long tileWidthMicros,
                                      Layout layout, int maxLeafTimestamps) {
        if (tileWidthMicros <= 0 || tileWidthMicros > MAX_TILE_WIDTH || maxLeafTimestamps <= 0
                || layout == null) {
            throw new IllegalArgumentException("invalid temporal layout");
        }
        return new TemporalIndex(tileWidthMicros, layout, maxLeafTimestamps, Map.of(), Set.of()).append(snapshot);
    }

    /**
     * Adds committed contributions, including older event times, to a new snapshot.
     *
     * @param additions distinct contributions within the supported time range
     * @return a new snapshot sharing unaffected roots
     * @throws IllegalArgumentException for duplicate identities or unsupported event times
     */
    public TemporalIndex append(List<Event> additions) {
        if (additions.isEmpty()) {
            return this;
        }
        Set<Identity> nextIdentities = new HashSet<>(identities);
        Map<Key, Map<Long, TreeMap<Long, StatePair>>> changes = new HashMap<>();
        for (Event event : additions) {
            if (!nextIdentities.add(identity(event))) {
                throw new IllegalArgumentException("duplicate contribution identity");
            }
            var byRoot = changes.computeIfAbsent(new Key(event.entity(), event.currency()), key -> new HashMap<>());
            var byTick = byRoot.computeIfAbsent(rootStart(event.micros()), start -> new TreeMap<>());
            StatePair state = byTick.computeIfAbsent(event.micros(), time -> new StatePair());
            state.all.add(event.amount());
            if (event.failed()) {
                state.failed.add(event.amount());
            }
        }

        var nextRoots = new HashMap<>(roots);
        changes.forEach((key, changedRoots) -> {
            NavigableMap<Long, Node> directory = new TreeMap<>();
            if (roots.containsKey(key)) {
                directory.putAll(roots.get(key));
            }
            changedRoots.forEach((start, ticks) -> {
                collect(directory.get(start), ticks);
                List<Tick> ordered = new ArrayList<>(ticks.size());
                ticks.forEach((time, state) -> ordered.add(new Tick(time, state)));
                directory.put(start, buildNode(start, start + tileWidth, ordered, 0, ordered.size()));
            });
            nextRoots.put(key, directory);
        });
        return new TemporalIndex(tileWidth, layout, maxLeafTimestamps, nextRoots, nextIdentities);
    }

    private static void collect(Node node, Map<Long, StatePair> ticks) {
        if (node == null) {
            return;
        }
        if (node.ticks() != null) {
            for (Tick tick : node.ticks()) {
                ticks.computeIfAbsent(tick.time(), unused -> new StatePair()).merge(tick.state());
            }
        } else {
            collect(node.left(), ticks);
            collect(node.right(), ticks);
        }
    }

    private Node buildNode(long start, long end, List<Tick> ticks, int from, int to) {
        if (from == to) {
            return null;
        }
        // The occupied span can fit a query band even when its aligned address does not.
        long occupiedStart = ticks.get(from).time();
        long occupiedEnd = ticks.get(to - 1).time() + 1;
        StatePair state = new StatePair();
        if (layout == Layout.FIXED || to - from <= maxLeafTimestamps) {
            for (int i = from; i < to; i++) {
                state.merge(ticks.get(i).state());
            }
            return new Node(occupiedStart, occupiedEnd, state, null, null, List.copyOf(ticks.subList(from, to)));
        }
        long midpoint = start + (end - start) / 2;
        int split = lowerBound(ticks, from, to, midpoint);
        Node left = buildNode(start, midpoint, ticks, from, split);
        Node right = buildNode(midpoint, end, ticks, split, to);
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        state.merge(left.state());
        state.merge(right.state());
        return new Node(occupiedStart, occupiedEnd, state, left, right, null);
    }

    private static int lowerBound(List<Tick> ticks, int lo, int hi, long time) {
        while (lo < hi) {
            int mid = lo + (hi - lo) / 2;
            if (ticks.get(mid).time() < time) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private long rootStart(long time) {
        // The admitted time and width bounds leave room for floor alignment on either side.
        return Math.floorDiv(time, tileWidth) * tileWidth;
    }

    /**
     * Evaluates arbitrary half-open windows over the immutable snapshot.
     *
     * @param features requested outputs within the supported time range
     * @param strategy method for folding the shared elemental bands
     * @return scalar outputs with exact null and numeric semantics, plus work counters
     */
    public Evaluation evaluate(List<Feature> features, Fold strategy) {
        return evaluate(features, strategy, List.of());
    }

    /**
     * Evaluates one snapshot represented by this base and a disjoint committed overlay.
     *
     * @param features requested outputs within the supported time range
     * @param strategy method for folding the shared elemental bands
     * @param committedDelta exact event projections from the same snapshot beyond base coverage
     * @return exact scalar outputs in request order with work counters
     * @throws IllegalArgumentException if any delta identity repeats within the base or delta
     */
    public Evaluation evaluate(List<Feature> features, Fold strategy, List<Event> committedDelta) {
        Objects.requireNonNull(strategy);
        Map<Key, List<IndexedFeature>> requests = new HashMap<>();
        for (int i = 0; i < features.size(); i++) {
            Feature feature = features.get(i);
            if (feature.window().start() < MIN_TIME || feature.window().end() > MAX_TIME_EXCLUSIVE) {
                throw new IllegalArgumentException("window outside temporal index");
            }
            requests.computeIfAbsent(new Key(feature.entity(), feature.currency()), key -> new ArrayList<>())
                    .add(new IndexedFeature(i, feature));
        }
        Map<Key, List<Event>> delta = new HashMap<>();
        Set<Identity> deltaIdentities = new HashSet<>();
        Counters counters = new Counters();
        for (Event event : committedDelta) {
            counters.deltaEvents++;
            Identity identity = identity(event);
            if (identities.contains(identity) || !deltaIdentities.add(identity)) {
                throw new IllegalArgumentException("duplicate contribution identity");
            }
            Key key = new Key(event.entity(), event.currency());
            if (requests.containsKey(key)) {
                delta.computeIfAbsent(key, unused -> new ArrayList<>()).add(event);
            }
        }
        var result = new ArrayList<Optional<Rational>>(Collections.nCopies(features.size(), Optional.empty()));
        requests.forEach((key, request) -> evaluateScope(request, roots.get(key), delta.getOrDefault(key, List.of()),
                strategy, result, counters));
        return new Evaluation(List.copyOf(result), counters.snapshot());
    }

    private static Identity identity(Event event) {
        if (event.micros() < MIN_TIME || event.micros() >= MAX_TIME_EXCLUSIVE) {
            throw new IllegalArgumentException("event time outside temporal index");
        }
        return new Identity(event.entity(), event.id());
    }

    private void evaluateScope(List<IndexedFeature> request, NavigableMap<Long, Node> directory, List<Event> delta,
                               Fold strategy, List<Optional<Rational>> results, Counters counters) {
        Map<Filter, Set<Window>> windows = new EnumMap<>(Filter.class);
        for (IndexedFeature spec : request) {
            windows.computeIfAbsent(spec.feature().filter(), filter -> new HashSet<>()).add(spec.feature().window());
        }
        Set<Window> union = new HashSet<>();
        windows.values().forEach(union::addAll);
        IntervalBands geometry = new IntervalBands(union);
        Map<Filter, IntervalBands> plans = new EnumMap<>(Filter.class);
        windows.forEach((filter, ranges) -> plans.put(filter, windows.size() == 1 ? geometry : new IntervalBands(ranges)));

        if (directory != null) {
            Long last = null;
            for (Window span : geometry.coveredRanges()) {
                counters.directorySeeks++;
                var candidates = directory.subMap(rootStart(span.start()), true, rootStart(span.end() - 1), true);
                for (var candidate : candidates.entrySet()) {
                    if (!candidate.getKey().equals(last)) {
                        cover(candidate.getValue(), geometry, plans, counters);
                        last = candidate.getKey();
                    }
                }
            }
        }

        for (Event event : delta) {
            plans.forEach((filter, bands) -> {
                if (filter == Filter.ALL || event.failed()) {
                    bands.add(event.micros(), event.amount());
                }
            });
        }

        Map<Filter, IntervalBands.Fold> folds = new EnumMap<>(Filter.class);
        windows.forEach((filter, ranges) -> folds.put(filter, plans.get(filter).prepare(ranges, strategy, counters)));
        Map<Filter, Map<Window, AggregateState>> totals = new EnumMap<>(Filter.class);
        for (IndexedFeature spec : request) {
            Feature feature = spec.feature();
            var byWindow = totals.computeIfAbsent(feature.filter(), filter -> new HashMap<>());
            AggregateState state = byWindow.computeIfAbsent(feature.window(), folds.get(feature.filter())::query);
            results.set(spec.position(), state.finish(feature.op()));
        }
    }

    private static void cover(Node node, IntervalBands geometry, Map<Filter, IntervalBands> plans, Counters counters) {
        counters.candidates++;
        if (!geometry.intersects(node.start(), node.end())) {
            return;
        }
        if (geometry.contains(node.start(), node.end())) {
            counters.summaries++;
            plans.forEach((filter, bands) -> bands.addSummary(node.start(), node.state().get(filter), counters));
        } else if (node.ticks() != null) {
            for (Tick tick : node.ticks()) {
                counters.boundaryAtoms++;
                counters.boundaryEvents += tick.state().all.rows();
                plans.forEach((filter, bands) -> bands.addSummary(tick.time(), tick.state().get(filter), counters));
            }
        } else {
            cover(node.left(), geometry, plans, counters);
            cover(node.right(), geometry, plans, counters);
        }
    }

    /**
     * Computes an encoded-size comparison for the current snapshot.
     *
     * @return tile and timestamp counts and the byte width of their numeric fields
     */
    public Representation representation() {
        long[] counts = new long[3];
        roots.values().forEach(directory -> directory.values().forEach(node -> measure(node, counts)));
        return new Representation(counts[0], counts[1], counts[2]);
    }

    private static void measure(Node node, long[] counts) {
        counts[0]++;
        counts[2] += 2 * Long.BYTES + 1 + node.state().encodedBytes();
        if (node.ticks() != null) {
            counts[1] += node.ticks().size();
            counts[2] += Integer.BYTES;
            for (Tick tick : node.ticks()) {
                counts[2] += Long.BYTES + tick.state().encodedBytes();
            }
        } else {
            measure(node.left(), counts);
            measure(node.right(), counts);
        }
    }
}
