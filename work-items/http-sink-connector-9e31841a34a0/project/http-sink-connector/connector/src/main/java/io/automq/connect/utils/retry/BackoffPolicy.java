package io.automq.connect.utils.retry;

public interface BackoffPolicy {
    long computeBackoffMillis(int attemptNumber);

    String type();
}
