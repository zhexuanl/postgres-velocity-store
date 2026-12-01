package io.velocity;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Exact aggregation over a caller-supplied snapshot of committed contributions. */
public final class Velocity {
    private Velocity() {}

    /** Identifies one entity by tenant, entity type and opaque identifier. */
    public record Entity(String tenant, String type, String id) {
        public Entity {
            requireText(tenant, "tenant");
            requireText(type, "entity type");
            requireText(id, "entity id");
        }
    }

    /**
     * A committed contribution identified by its entity and immutable event ID.
     * Time is signed UTC microseconds since the Unix epoch. The maximum signed tick
     * is reserved for an exclusive endpoint. Amount is nullable and expressed in
     * minor units of the case-sensitive currency tag.
     */
    public record Event(Entity entity, String id, long micros, String currency, Long amount,
                        boolean failed) {
        public Event {
            Objects.requireNonNull(entity);
            requireText(id, "event id");
            requireText(currency, "currency");
            if (micros == Long.MAX_VALUE) {
                throw new IllegalArgumentException("event time needs a representable exclusive endpoint");
            }
        }
    }

    /** A half-open interval of UTC microseconds. Equal endpoints represent the empty set. */
    public record Window(long start, long end) {
        public Window {
            if (start > end) {
                throw new IllegalArgumentException("window start exceeds end");
            }
        }
    }

    /** Registered predicates for unconditional and failed contributions. */
    public enum Filter { ALL, FAILED }

    /** COUNT counts matching rows. The remaining operations ignore null amounts. */
    public enum Op { COUNT, COUNT_AMOUNT, SUM, AVG, MIN, MAX }

    /** A scalar requested for one entity, currency, predicate and event-time interval. */
    public record Feature(Entity entity, String currency, Filter filter, Window window, Op op) {
        public Feature {
            Objects.requireNonNull(entity);
            requireText(currency, "currency");
            Objects.requireNonNull(filter);
            Objects.requireNonNull(window);
            Objects.requireNonNull(op);
        }
    }

    /** An exact scalar in lowest terms with a strictly positive denominator. */
    public record Rational(BigInteger numerator, BigInteger denominator) {
        public Rational {
            Objects.requireNonNull(numerator);
            if (denominator.signum() <= 0) {
                throw new IllegalArgumentException("denominator must be positive");
            }
            BigInteger divisor = numerator.gcd(denominator);
            numerator = numerator.divide(divisor);
            denominator = denominator.divide(divisor);
        }
    }

    private record Identity(Entity entity, String eventId) {}

    private record Scope(Entity entity, String currency, Filter filter) {
        Scope(Feature feature) {
            this(feature.entity(), feature.currency(), feature.filter());
        }
    }

    /**
     * Evaluates all requested features against a single logical snapshot.
     *
     * @param snapshot committed contributions in arbitrary order, unique by (entity, event ID)
     * @param features requested outputs, including any repeated definitions
     * @return immutable results in request order, with empty optionals for SQL nulls
     * @throws IllegalArgumentException if a contribution identity occurs twice
     */
    public static List<Optional<Rational>> evaluate(List<Event> snapshot, List<Feature> features) {
        Map<Scope, Set<Window>> windows = new HashMap<>();
        for (Feature feature : features) {
            windows.computeIfAbsent(new Scope(feature), unused -> new HashSet<>())
                    .add(feature.window());
        }
        Map<Scope, IntervalBands> plans = new HashMap<>();
        windows.forEach((scope, ranges) -> plans.put(scope, new IntervalBands(ranges)));

        Set<Identity> identities = new HashSet<>();
        for (Event event : snapshot) {
            if (!identities.add(new Identity(event.entity(), event.id()))) {
                throw new IllegalArgumentException("duplicate contribution identity");
            }
            accumulate(plans, event, Filter.ALL);
            if (event.failed()) {
                accumulate(plans, event, Filter.FAILED);
            }
        }

        List<Optional<Rational>> results = new ArrayList<>(features.size());
        for (Feature feature : features) {
            results.add(plans.get(new Scope(feature)).result(feature.window(), feature.op()));
        }
        return List.copyOf(results);
    }

    private static void accumulate(Map<Scope, IntervalBands> plans, Event event, Filter filter) {
        IntervalBands plan = plans.get(new Scope(event.entity(), event.currency(), filter));
        if (plan != null) {
            plan.add(event.micros(), event.amount());
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must be nonblank");
        }
    }
}
