package io.automq.connect.utils.validators.all;

import java.util.Optional;
import java.util.concurrent.Callable;

final class ConfigValidationCheck implements ConfigValidationResult.ValidationOperation {
    private final String[] keys;
    private final ConfigValidationResult result;

    ConfigValidationCheck(String[] keys, ConfigValidationResult result) {
        this.keys = keys;
        this.result = result;
    }

    @Override
    public void then(Runnable check) {
        try {
            check.run();
        } catch (RuntimeException e) {
            result.recordErrors(e.getMessage(), keys);
        }
    }

    @Override
    public <T> Optional<T> thenReturn(Callable<T> check) {
        try {
            return Optional.ofNullable(check.call());
        } catch (Exception e) {
            result.recordErrors(e.getMessage(), keys);
            return Optional.empty();
        }
    }
}
