package io.automq.connect.utils.retry;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Bounded retry/backoff counter used by HTTP request delivery. */
public final class RetryCounter implements AutoCloseable {
    private static final long SLEEP_INCREMENT_MS = 2_000L;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final int minRetries;
    private final int maxRetries;
    private final long maxTotalRetryTimeoutMillis;
    private final BackoffPolicy policy;
    private long stopTimeMillis = -1L;
    private int retryAttempts;
    private String name = "";

    public static RetryCounter using(int minRetries, int maxRetries, BackoffPolicy policy) {
        return using(minRetries, maxRetries, Long.MAX_VALUE, TimeUnit.MILLISECONDS, policy);
    }

    public static RetryCounter using(
            int minRetries, int maxRetries, long timeout, TimeUnit unit, BackoffPolicy policy) {
        return new RetryCounter(minRetries, maxRetries, unit.toMillis(timeout), policy);
    }

    private RetryCounter(int minRetries, int maxRetries, long timeoutMillis, BackoffPolicy policy) {
        if (minRetries < 0 || maxRetries < minRetries) {
            throw new IllegalArgumentException("Invalid retry bounds");
        }
        if (timeoutMillis <= 0 || policy == null) {
            throw new IllegalArgumentException("Invalid retry timeout or backoff policy");
        }
        this.minRetries = minRetries;
        this.maxRetries = maxRetries;
        this.maxTotalRetryTimeoutMillis = timeoutMillis;
        this.policy = policy;
    }

    public RetryCounter name(String name) {
        this.name = name == null ? "" : name;
        return this;
    }

    public String name() {
        return name;
    }

    public void reset() {
        retryAttempts = 0;
        stopTimeMillis = -1L;
    }

    public boolean backoffAfterFailedAttempt()
            throws RetryCountExceeded, BackoffInterruptedException, RetryTimeoutExceeded {
        return backoffAfterFailedAttempt(null);
    }

    public boolean backoffAfterFailedAttempt(String reason)
            throws RetryCountExceeded, BackoffInterruptedException, RetryTimeoutExceeded {
        if (retryAttempts < minRetries) {
            retryAttempts++;
            return false;
        }
        if (retryAttempts >= maxRetries) {
            throw new RetryCountExceeded(
                    name, "Exceeded the maximum number of retries (" + maxRetries + ")");
        }
        long remaining = timeRemaining();
        if (remaining <= 0) {
            throw new RetryTimeoutExceeded(
                    name, "Exceeded the maximum retry time (" + maxTotalRetryTimeoutMillis + ")");
        }
        long delay = Math.min(policy.computeBackoffMillis(retryAttempts - minRetries), remaining);
        long start = System.currentTimeMillis();
        if (!sleep(delay)) {
            throw new BackoffInterruptedException(name, System.currentTimeMillis() - start);
        }
        retryAttempts++;
        return true;
    }

    @Override
    public void close() {
        running.set(false);
    }

    private long timeRemaining() {
        if (maxTotalRetryTimeoutMillis == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long now = System.currentTimeMillis();
        if (stopTimeMillis < 0) {
            stopTimeMillis = now + maxTotalRetryTimeoutMillis;
            if (stopTimeMillis < 0) {
                stopTimeMillis = Long.MAX_VALUE;
            }
        }
        return stopTimeMillis - now;
    }

    private boolean sleep(long millis) {
        long remaining = millis;
        while (running.get() && remaining > 0) {
            long started = System.currentTimeMillis();
            try {
                Thread.sleep(Math.min(remaining, SLEEP_INCREMENT_MS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            remaining -= Math.max(1L, System.currentTimeMillis() - started);
        }
        return running.get();
    }

    public static class RetryCounterException extends Exception {
        private final String counterName;

        protected RetryCounterException(String counterName, String message) {
            super((counterName == null ? "" : counterName) + message);
            this.counterName = counterName == null ? "" : counterName;
        }

        public String getCounterName() {
            return counterName;
        }
    }

    public static final class BackoffInterruptedException extends RetryCounterException {
        private final long elapsedTimeInMillis;

        public BackoffInterruptedException(String counterName, long elapsedTimeInMillis) {
            super(counterName, "Backoff has been halted after " + elapsedTimeInMillis + " ms");
            this.elapsedTimeInMillis = elapsedTimeInMillis;
        }

        public long getElapsedTimeInMillis() {
            return elapsedTimeInMillis;
        }
    }

    public static final class RetryCountExceeded extends RetryCounterException {
        public RetryCountExceeded(String counterName, String message) {
            super(counterName, message);
        }
    }

    public static final class RetryTimeoutExceeded extends RetryCounterException {
        public RetryTimeoutExceeded(String counterName, String message) {
            super(counterName, message);
        }
    }
}
