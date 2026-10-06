package io.automq.connect.utils.validators.all;

import java.util.Optional;
import java.util.concurrent.Callable;

final class NoOpValidationCheck implements ConfigValidationResult.ValidationOperation {
    static final NoOpValidationCheck INSTANCE = new NoOpValidationCheck();

    private NoOpValidationCheck() {
    }

    @Override
    public void then(Runnable check) {
        // Deliberately skipped because the prerequisite configuration is invalid.
    }

    @Override
    public <T> Optional<T> thenReturn(Callable<T> check) {
        return Optional.empty();
    }
}
