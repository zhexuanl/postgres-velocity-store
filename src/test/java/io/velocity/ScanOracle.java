package io.velocity;

import static java.math.BigInteger.ONE;
import static java.math.BigInteger.ZERO;

import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** Direct evaluation of one feature over a snapshot of distinct committed contributions. */
final class ScanOracle {
    record Fraction(BigInteger numerator, BigInteger denominator) {}

    private ScanOracle() {}

    static Optional<Fraction> evaluate(List<Event> snapshot, Feature feature) {
        var amounts = new ArrayList<BigInteger>();
        long matches = 0;
        for (Event event : snapshot) {
            if (!event.entity().tenant().equals(feature.entity().tenant())
                    || !event.entity().type().equals(feature.entity().type())
                    || !event.entity().id().equals(feature.entity().id())
                    || !event.currency().equals(feature.currency())
                    || event.micros() < feature.window().start()
                    || event.micros() >= feature.window().end()
                    || (feature.filter() == Filter.FAILED && !event.failed())) {
                continue;
            }
            matches++;
            if (event.amount() != null) {
                amounts.add(BigInteger.valueOf(event.amount()));
            }
        }
        BigInteger count = BigInteger.valueOf(amounts.size());
        return switch (feature.op()) {
            case COUNT -> Optional.of(new Fraction(BigInteger.valueOf(matches), ONE));
            case COUNT_AMOUNT -> Optional.of(new Fraction(count, ONE));
            case MIN -> amounts.isEmpty() ? Optional.empty() : Optional.of(new Fraction(Collections.min(amounts), ONE));
            case MAX -> amounts.isEmpty() ? Optional.empty() : Optional.of(new Fraction(Collections.max(amounts), ONE));
            case SUM, AVG -> {
                if (amounts.isEmpty()) {
                    yield Optional.empty();
                }
                BigInteger total = amounts.stream().reduce(ZERO, BigInteger::add);
                BigInteger denominator = switch (feature.op()) {
                    case AVG -> count;
                    default -> ONE;
                };
                yield Optional.of(new Fraction(total, denominator));
            }
        };
    }
}
