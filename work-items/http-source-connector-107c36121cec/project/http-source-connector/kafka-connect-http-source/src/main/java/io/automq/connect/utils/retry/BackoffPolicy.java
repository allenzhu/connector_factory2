package io.automq.connect.utils.retry;

public interface BackoffPolicy {
    public long computeBackoffMillis(int var1);

    public String type();
}
