package io.automq.connect.utils.retry;

import java.util.Objects;
import java.util.concurrent.Callable;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RetryPolicy {
    private static final Logger LOG = LoggerFactory.getLogger(RetryPolicy.class);

    private final int maxAttempts;
    private final RetryCondition whenError;

    protected RetryPolicy(Builder builder) {
        maxAttempts = builder.maxAttempts;
        whenError = builder.whenError;
    }

    public static Builder builder() {
        return new Builder();
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public int maxRetries() {
        return maxAttempts - 1;
    }

    public RetryCondition retryCondition() {
        return whenError;
    }

    public <T> T call(String description, Callable<T> function) {
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(function, "function");

        int attempt = 0;
        while (true) {
            attempt++;
            try {
                return function.call();
            } catch (Exception failure) {
                if (!whenError.isRetriable(failure)) {
                    throw new ConnectException(failureMessage(description, attempt, failure), failure);
                }
                if (attempt >= maxAttempts) {
                    throw new RetryCountExceeded(
                        failureMessage(description, attempt, failure), maxAttempts, failure);
                }
                LOG.debug(
                    "Retrying to {} (attempt {} of {}) after previous retriable error",
                    description,
                    attempt,
                    maxAttempts,
                    failure);
            }
        }
    }

    private String failureMessage(String description, int attempt, Exception failure) {
        if (maxAttempts == 1) {
            return "Failed on 1st attempt to " + description + ": " + failure.getMessage();
        }
        if (attempt == maxAttempts) {
            return "Failed after " + maxAttempts + " attempts to " + description + ": " + failure.getMessage();
        }
        return "Failed on attempt " + attempt + " of " + maxAttempts + " to " + description + ": "
            + failure.getMessage();
    }

    public static final class Builder {
        private int maxAttempts = 1;
        private RetryCondition whenError = RetryCondition.never();

        public Builder withNoRetries() {
            return maxAttempts(1);
        }

        public Builder maxRetries(int maxRetries) {
            return maxAttempts(1 + maxRetries);
        }

        public Builder maxAttempts(int attempts) {
            if (attempts < 1) {
                throw new IllegalArgumentException(
                    String.format("Maximum number of attempts (%d) must be positive.", attempts));
            }
            maxAttempts = attempts;
            return this;
        }

        public Builder when(RetryCondition retryCondition) {
            whenError = Objects.requireNonNull(retryCondition, "retryCondition");
            if (maxAttempts <= 1) {
                throw new IllegalArgumentException("The retry condition will never be called since maxAttempts=1");
            }
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(this);
        }
    }
}
