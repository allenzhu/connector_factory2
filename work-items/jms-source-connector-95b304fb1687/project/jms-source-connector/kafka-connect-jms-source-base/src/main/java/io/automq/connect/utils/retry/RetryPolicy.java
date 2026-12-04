package io.automq.connect.utils.retry;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

public final class RetryPolicy {
    private static final Logger log = LoggerFactory.getLogger(RetryPolicy.class);

    private final int maxAttempts;
    private final RetryCondition condition;
    private final BackoffPolicy backoffPolicy;
    private final Optional<Duration> maxRetryTimeout;

    private RetryPolicy(Builder builder) {
        this.maxAttempts = builder.maxAttempts;
        this.condition = builder.condition;
        this.backoffPolicy = builder.backoffPolicy;
        this.maxRetryTimeout = builder.maxRetryTimeout;
    }

    public static Builder builder() {
        return new Builder();
    }

    public <T> T call(String description, CheckedCallable<T> function) {
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(function, "function");
        long startedNanos = System.nanoTime();
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                return function.call();
            } catch (Throwable failure) {
                if (failure instanceof Error error) {
                    throw error;
                }
                if (!condition.isRetriable(failure) || attempt >= maxAttempts) {
                    throw asConnectException(description, attempt, failure);
                }
                Duration elapsed = Duration.ofNanos(System.nanoTime() - startedNanos);
                if (maxRetryTimeout.isPresent() && elapsed.compareTo(maxRetryTimeout.get()) >= 0) {
                    throw asConnectException(description, attempt, failure);
                }
                Duration delay = backoffPolicy.delay(attempt);
                if (maxRetryTimeout.isPresent()) {
                    Duration remaining = maxRetryTimeout.get().minus(elapsed);
                    if (remaining.isNegative() || remaining.isZero()) {
                        throw asConnectException(description, attempt, failure);
                    }
                    if (delay.compareTo(remaining) > 0) {
                        delay = remaining;
                    }
                }
                log.debug(
                        "Retrying {} after attempt {} with delay {} ms",
                        description,
                        attempt,
                        delay.toMillis(),
                        failure);
                try {
                    Thread.sleep(delay.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    Duration totalElapsed = Duration.ofNanos(System.nanoTime() - startedNanos);
                    throw new RetryBackoffInterrupted(
                            "Interrupted while retrying " + description, totalElapsed, interrupted);
                }
            }
        }
    }

    private static ConnectException asConnectException(
            String description, int attempt, Throwable failure) {
        if (failure instanceof ConnectException connectException) {
            return connectException;
        }
        return new ConnectException("Failed to " + description + " on attempt " + attempt, failure);
    }

    @FunctionalInterface
    public interface CheckedCallable<T> {
        T call() throws Throwable;
    }

    public static final class Builder {
        private int maxAttempts = 1;
        private RetryCondition condition = RetryCondition.never();
        private BackoffPolicy backoffPolicy = BackoffPolicies.noBackoff();
        private Optional<Duration> maxRetryTimeout = Optional.empty();

        public Builder withNoRetries() {
            this.maxAttempts = 1;
            return this;
        }

        public Builder maxAttempts(int maxAttempts) {
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be positive");
            }
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder maxRetryTimeout(Duration maxRetryTimeout) {
            this.maxRetryTimeout = Optional.ofNullable(maxRetryTimeout);
            return this;
        }

        public Builder backoffPolicy(BackoffPolicy backoffPolicy) {
            this.backoffPolicy = Objects.requireNonNull(backoffPolicy, "backoffPolicy");
            return this;
        }

        public Builder when(RetryCondition condition) {
            this.condition = Objects.requireNonNull(condition, "condition");
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(this);
        }
    }
}
