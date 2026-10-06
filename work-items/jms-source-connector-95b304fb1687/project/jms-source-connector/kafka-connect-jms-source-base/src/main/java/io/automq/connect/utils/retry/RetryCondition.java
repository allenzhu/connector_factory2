package io.automq.connect.utils.retry;

import java.util.Objects;

@FunctionalInterface
public interface RetryCondition {
    boolean isRetriable(Throwable failure);

    default RetryCondition or(RetryCondition other) {
        Objects.requireNonNull(other, "other");
        return failure -> isRetriable(failure) || other.isRetriable(failure);
    }

    static RetryCondition never() {
        return ignored -> false;
    }

    static RetryCondition retryOnConnectRetriable() {
        return failure ->
                hasCause(failure, org.apache.kafka.connect.errors.RetriableException.class);
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
        Throwable current = failure;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
