package io.automq.connect.utils.retry;

class NoBackoffPolicy implements BackoffPolicy {
    NoBackoffPolicy() {}

    @Override
    public long computeBackoffMillis(int attemptNumber) {
        return 0L;
    }

    @Override
    public String type() {
        return "no";
    }
}
