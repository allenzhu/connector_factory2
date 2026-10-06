package io.automq.connect.utils.retry;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

public final class BackoffPolicies {
    private BackoffPolicies() {
    }

    public static BackoffPolicy noBackoff() {
        return ignored -> Duration.ZERO;
    }

    public static BackoffPolicy exponentialJitter(
            Duration initialBackoff, Duration maximumBackoff) {
        Objects.requireNonNull(initialBackoff, "initialBackoff");
        Objects.requireNonNull(maximumBackoff, "maximumBackoff");
        if (initialBackoff.isNegative() || maximumBackoff.isNegative()) {
            throw new IllegalArgumentException("Backoff durations must not be negative");
        }
        return failedAttempts -> {
            int exponent = Math.min(Math.max(failedAttempts - 1, 0), 30);
            long initialMillis = initialBackoff.toMillis();
            long maximumMillis = maximumBackoff.toMillis();
            long scaled;
            try {
                scaled = Math.multiplyExact(initialMillis, 1L << exponent);
            } catch (ArithmeticException overflow) {
                scaled = maximumMillis;
            }
            long bound = Math.min(scaled, maximumMillis);
            if (bound <= 1L) {
                return Duration.ofMillis(Math.max(bound, 0L));
            }
            return Duration.ofMillis(ThreadLocalRandom.current().nextLong(1L, bound + 1L));
        };
    }
}
