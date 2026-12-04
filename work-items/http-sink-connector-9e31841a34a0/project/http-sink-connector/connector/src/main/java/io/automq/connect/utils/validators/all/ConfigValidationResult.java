package io.automq.connect.utils.validators.all;

import java.util.Optional;
import java.util.concurrent.Callable;

/** Result contract shared by cross-field connector configuration validators. */
public interface ConfigValidationResult {
    boolean isValid(String key);

    default boolean isNotValid(String key) {
        return !isValid(key);
    }

    default boolean areEachValid(String... keys) {
        for (String key : keys) {
            if (!isValid(key)) {
                return false;
            }
        }
        return true;
    }

    default boolean areAnyNotValid(String... keys) {
        return !areEachValid(keys);
    }

    void recordError(String message, String key);

    default void recordErrors(String message, String... keys) {
        for (String key : keys) {
            recordError(message, key);
        }
    }

    default ValidationOperation whenValid(String key) {
        return isValid(key)
                ? new ConfigValidationCheck(new String[]{key}, this)
                : NoOpValidationCheck.INSTANCE;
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
