package io.automq.connect.utils.retry;

import java.time.Duration;
import java.util.Objects;

public class RetryTimeoutExceeded extends RetryPolicyException {
    private final Duration timeout;

    public RetryTimeoutExceeded(String msg, Duration timeout, Exception lastException) {
        super(msg, lastException);
        this.timeout = Objects.requireNonNull(timeout);
    }

    public Duration timeout() {
        return this.timeout;
    }
}
