package io.automq.connect.utils.retry;

import java.time.Duration;

@FunctionalInterface
public interface BackoffPolicy {
    Duration delay(int failedAttempts);
}
