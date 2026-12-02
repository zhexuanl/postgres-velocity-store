package io.velocity;

import io.velocity.Velocity.Op;
import io.velocity.Velocity.Rational;
import java.math.BigInteger;
import java.util.Optional;

/** Mergeable sufficient statistics for disjoint contributions in the same aggregate scope. */
final class AggregateState {
    private long rows;
    private long amounts;
    private BigInteger sum = BigInteger.ZERO;
    private long min = Long.MAX_VALUE;
    private long max = Long.MIN_VALUE;

    void add(Long amount) {
        rows = Math.incrementExact(rows);
        if (amount != null) {
            amounts = Math.incrementExact(amounts);
            sum = sum.add(BigInteger.valueOf(amount));
            min = Math.min(min, amount);
            max = Math.max(max, amount);
        }
    }

    void merge(AggregateState other) {
        rows = Math.addExact(rows, other.rows);
        amounts = Math.addExact(amounts, other.amounts);
        sum = sum.add(other.sum);
        min = Math.min(min, other.min);
        max = Math.max(max, other.max);
    }

    int encodedBytes() {
        // Four signed 64-bit fields and a length-prefixed signed integer.
        return 4 * Long.BYTES + Integer.BYTES + sum.bitLength() / Byte.SIZE + 1;
    }

    long rows() {
        return rows;
    }

    static AggregateState fromTile(long rows, long amounts, BigInteger sum, Long min, Long max) {
        AggregateState state = new AggregateState();
        state.rows = rows;
        state.amounts = amounts;
        state.sum = sum;
        if (amounts != 0) {
            state.min = min;
            state.max = max;
        }
        return state;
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
