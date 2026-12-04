package io.automq.connect.utils.validators.all;

import java.util.Optional;
import java.util.concurrent.Callable;

public interface ConfigValidationResult {
    public boolean isValid(String var1);

    public default boolean isNotValid(String key) {
        return !this.isValid(key);
    }

    public default boolean areEachValid(String... keys) {
        for (String key : keys) {
            if (this.isValid(key)) continue;
            return false;
        }
        return true;
    }

    public default boolean areAnyNotValid(String... keys) {
        return !this.areEachValid(keys);
    }

    public void recordError(String var1, String var2);

    public default void recordErrors(String message, String... keys) {
        for (String key : keys) {
            this.recordError(message, key);
        }
    }

    public default ValidationOperation whenValid(String key) {
        if (this.isValid(key)) {
            return new ConfigValidationCheck(new String[] {key}, this);
        }
        return NoOpValidationCheck.INSTANCE;
    }

    public default ValidationOperation whenEachAreValid(String... keys) {
        if (this.areEachValid(keys)) {
            return new ConfigValidationCheck(keys, this);
        }
        return NoOpValidationCheck.INSTANCE;
    }

    public static interface ValidationOperation {
        public void then(Runnable var1);

        public <T> Optional<T> thenReturn(Callable<T> var1);
    }
}
