package io.automq.connect.utils.retry;

import java.util.Arrays;
import java.util.Objects;

@FunctionalInterface
public interface RetryCondition {
    boolean isRetriable(Exception failure);

    static RetryCondition never() {
        return failure -> false;
    }

    @SafeVarargs
    static RetryCondition retryOn(Class<? extends Exception>... errorClasses) {
        Objects.requireNonNull(errorClasses, "errorClasses");
        if (errorClasses.length == 0) {
            throw new IllegalArgumentException("At least one exception class must be specified");
        }
        return failure -> Arrays.stream(errorClasses).anyMatch(errorClass -> errorClass.isInstance(failure));
    }
}
