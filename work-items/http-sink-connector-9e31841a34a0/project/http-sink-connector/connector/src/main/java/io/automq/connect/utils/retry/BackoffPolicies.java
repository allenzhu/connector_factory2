package io.automq.connect.utils.retry;

import java.time.Duration;
import java.util.Objects;

public final class BackoffPolicies {
    private static final BackoffPolicy NO_BACKOFF =
            new BackoffPolicy() {
                @Override
                public long computeBackoffMillis(int attemptNumber) {
                    return 0L;
                }

                @Override
                public String type() {
                    return "no";
                }
            };

    private BackoffPolicies() {
    }

    public static BackoffPolicy noBackoff() {
        return NO_BACKOFF;
    }

    public static BackoffPolicy constantBackoff(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("The backoff duration must be positive");
        }
        long millis = duration.toMillis();
        return new BackoffPolicy() {
            @Override
            public long computeBackoffMillis(int attemptNumber) {
                return millis;
            }

            @Override
            public String type() {
                return "constant (" + millis + " ms)";
            }
        };
    }

    public static BackoffPolicy exponentialJitter(Duration initialBackoff) {
        return exponentialJitter(initialBackoff, Duration.ofHours(24));
    }

    public static BackoffPolicy exponentialJitter(Duration initialBackoff, Duration maxRetryTime) {
        Objects.requireNonNull(initialBackoff, "initialBackoff");
        Objects.requireNonNull(maxRetryTime, "maxRetryTime");
        if (initialBackoff.isNegative()
                || maxRetryTime.isNegative()
                || maxRetryTime.compareTo(initialBackoff) < 0) {
            throw new IllegalArgumentException("Invalid retry backoff bounds");
        }
        long initial = initialBackoff.toMillis();
        long max = maxRetryTime.toMillis();
        return new BackoffPolicy() {
            @Override
            public long computeBackoffMillis(int attemptNumber) {
                long cap = initial;
                if (attemptNumber > 0) {
                    int shift = Math.min(attemptNumber, 62);
                    cap = initial == 0 ? 1L : initial << shift;
                    if (cap < 0 || cap > max) {
                        cap = max;
                    }
                }
                cap = Math.min(cap, max);
                if (cap <= 0) {
                    return 0L;
                }
                return java.util.concurrent.ThreadLocalRandom.current().nextLong(cap);
            }

            @Override
            public String type() {
                return String.format("exponential (%s-%s ms)", initial, max);
            }
        };
    }
}
