package io.automq.connect.databricks.deltalake.util;

import java.sql.SQLException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class RetryUtil {
    private static final Logger log = LoggerFactory.getLogger(RetryUtil.class);

    private RetryUtil() {
    }

    public static void exponentialBackoffRetry(
            Runnable runnable,
            Function<Throwable, Boolean> retryCondition,
            int totalNumIterations,
            long delayInMillis)
            throws ConnectException {
        long expDelayInMillis = delayInMillis;
        for (int i = 1; i <= totalNumIterations; ++i) {
            try {
                runnable.run();
                break;
            } catch (Throwable t) {
                if (retryCondition.apply(t).booleanValue()) {
                    log.warn(
                            "Attempt {} of {} failed: {}",
                            i,
                            totalNumIterations,
                            RetryUtil.describe(t),
                            SafeExceptionTrace.of(t));
                    if (i == totalNumIterations) {
                        RetryUtil.wrapAndThrowAsConnectException(t);
                        continue;
                    }
                    log.warn(
                            "Awaiting {} milliseconds before retrying.", (Object) expDelayInMillis);
                    RetryUtil.await(expDelayInMillis);
                    expDelayInMillis <<= 1;
                    continue;
                }
                RetryUtil.wrapAndThrowAsConnectException(t);
                continue;
            }
        }
    }

    private static void wrapAndThrowAsConnectException(Throwable t) throws ConnectException {
        String reason = AllowlistedFailureReason.of(t);
        throw new ConnectException(
                "Delta Lake operation failed: "
                        + RetryUtil.describe(t)
                        + (reason.isEmpty() ? "" : "." + reason));
    }

    private static String describe(Throwable t) {
        Set seen = Collections.newSetFromMap(new IdentityHashMap());
        for (Throwable cause = t; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (!(cause instanceof SQLException)) continue;
            SQLException sqlException = (SQLException) cause;
            return String.format(
                    "%s (SQLState=%s, vendorCode=%d)",
                    cause.getClass().getName(),
                    sqlException.getSQLState(),
                    sqlException.getErrorCode());
        }
        return t.getClass().getName();
    }

    private static void await(long millis) {
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
