package io.automq.provider.integration.common.util;

import io.automq.provider.integration.common.exception.RetryableMiddlewareException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Callable;
import java.util.function.Predicate;

public final class RetryUtils {
    private static final Logger log = LoggerFactory.getLogger(RetryUtils.class);
    private static final long MAX_DELAY_MILLIS = 30_000L;
    private static final double JITTER_FACTOR = 0.25;

    private RetryUtils() {
    }

    public static <T> T exponentialBackoffRetry(
            Callable<T> callable, int maxRetries, int initialDelayMillis) throws Exception {
        return exponentialBackoffRetry(
                callable,
                maxRetries,
                initialDelayMillis,
                exception -> exception instanceof RetryableMiddlewareException);
    }

    static <T> T exponentialBackoffRetry(
            Callable<T> callable,
            int maxRetries,
            int initialDelayMillis,
            Predicate<Exception> retryable)
            throws Exception {
        long delayMillis = initialDelayMillis;
        Exception lastException = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                if (attempt > 0) {
                    long jitter = (long) (delayMillis * JITTER_FACTOR * Math.random());
                    long sleepMillis = delayMillis + jitter;
                    log.warn(
                            "Retry attempt {}/{} after {} ms",
                            attempt,
                            maxRetries,
                            sleepMillis,
                            lastException);
                    Thread.sleep(sleepMillis);
                }
                return callable.call();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedException("Retry interrupted");
            } catch (Exception e) {
                lastException = e;
                if (!retryable.test(e) || attempt >= maxRetries) {
                    throw e;
                }
                delayMillis = Math.min(delayMillis * 2L, MAX_DELAY_MILLIS);
            }
        }
        throw lastException;
    }
}
