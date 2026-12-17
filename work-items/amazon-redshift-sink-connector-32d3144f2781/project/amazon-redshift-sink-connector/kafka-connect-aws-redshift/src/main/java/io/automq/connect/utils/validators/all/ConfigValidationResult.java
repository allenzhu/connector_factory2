package io.automq.connect.utils.validators.all;

public interface ConfigValidationResult {
    boolean isValid(String key);

    void recordError(String message, String key);

    default boolean areAnyNotValid(String... keys) {
        for (String key : keys) {
            if (!isValid(key)) {
                return true;
            }
        }
        return false;
    }

    default void recordErrors(String message, String... keys) {
        for (String key : keys) {
            recordError(message, key);
        }
    }
}
