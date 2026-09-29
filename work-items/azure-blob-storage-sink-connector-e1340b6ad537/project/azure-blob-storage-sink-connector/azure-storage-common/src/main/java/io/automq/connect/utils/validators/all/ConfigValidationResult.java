package io.automq.connect.utils.validators.all;

import java.util.Optional;
import java.util.concurrent.Callable;

public interface ConfigValidationResult {
    boolean isValid(String key);

    void recordError(String message, String key);

    default void recordErrors(String message, String... keys) {
        for (String key : keys) {
            recordError(message, key);
        }
    }

    default boolean areEachValid(String... keys) {
        for (String key : keys) {
            if (!isValid(key)) {
                return false;
            }
        }
        return true;
    }

    default ValidationOperation whenEachAreValid(String... keys) {
        return areEachValid(keys)
                ? new ConfigValidationCheck(keys, this)
                : NoOpValidationCheck.INSTANCE;
    }

    interface ValidationOperation {
        void then(Runnable check);

        <T> Optional<T> thenReturn(Callable<T> check);
    }
}
