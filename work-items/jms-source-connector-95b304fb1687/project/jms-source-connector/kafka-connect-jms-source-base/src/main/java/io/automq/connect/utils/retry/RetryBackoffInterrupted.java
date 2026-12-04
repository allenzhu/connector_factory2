package io.automq.connect.utils.retry;

import org.apache.kafka.connect.errors.ConnectException;

import java.time.Duration;

public class RetryBackoffInterrupted extends ConnectException {
    private final Duration elapsed;

    public RetryBackoffInterrupted(String message, Duration elapsed, Throwable cause) {
        super(message, cause);
        this.elapsed = elapsed;
    }

    public Duration elapsed() {
        return elapsed;
    }
}
