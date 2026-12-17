package io.automq.connect.aws.redshift.jdbc.util;

import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.IdentityHashMap;
import java.util.Map;

public final class LogUtil {
    private static final String REDACTED_VALUE = "<redacted>";

    private LogUtil() {
    }

    public static SQLException trimSensitiveData(SQLException failure) {
        return redactSensitiveData(failure);
    }

    public static Throwable trimSensitiveData(Throwable failure) {
        return redactSensitiveData(failure);
    }

    public static SQLException redactSensitiveData(SQLException failure) {
        return (SQLException) redactSensitiveData((Throwable) failure);
    }

    public static Throwable redactSensitiveData(Throwable failure) {
        return copyForLogging(failure, new IdentityHashMap<>());
    }

    // Drivers may share a cause with getNextException(), or link back to a parent.
    // Reuse finished copies and drop only the back edge of a cycle.
    private static Throwable copyForLogging(Throwable failure, Map<Throwable, Throwable> copies) {
        if (failure == null || failure instanceof RedactedSqlException
            || failure instanceof RedactedBatchUpdateException) {
            return failure;
        }
        if (copies.containsKey(failure)) {
            return copies.get(failure);
        }
        copies.put(failure, null);
        Throwable cause = copyForLogging(failure.getCause(), copies);
        Throwable safe;
        if (failure instanceof SQLException sql) {
            SQLException copy = sql instanceof BatchUpdateException batch
                ? new RedactedBatchUpdateException(batch, cause)
                : new RedactedSqlException(sql, cause);
            SQLException next = (SQLException) copyForLogging(sql.getNextException(), copies);
            if (next != null) {
                copy.setNextException(next);
                // A plain printStackTrace does not render JDBC's next-exception chain.
                if (next != cause) {
                    copy.addSuppressed(next);
                }
            }
            safe = copy;
        } else {
            safe = new Exception(REDACTED_VALUE + " [class=" + failure.getClass().getName() + "]", cause);
        }
        safe.setStackTrace(failure.getStackTrace());
        for (Throwable suppressed : failure.getSuppressed()) {
            Throwable nested = copyForLogging(suppressed, copies);
            if (nested != null) {
                safe.addSuppressed(nested);
            }
        }
        copies.put(failure, safe);
        return safe;
    }

    private static String buildRedactedMessage(SQLException failure, long[] updateCounts) {
        StringBuilder message = new StringBuilder(REDACTED_VALUE)
            .append(" [class=").append(failure.getClass().getName())
            .append("; SQLState=").append(safeSqlState(failure.getSQLState()))
            .append("; errorCode=").append(failure.getErrorCode());
        if (updateCounts != null) {
            int failedIndex = -1;
            for (int i = 0; i < updateCounts.length; i++) {
                if (updateCounts[i] == Statement.EXECUTE_FAILED) {
                    failedIndex = i;
                    break;
                }
            }
            message.append("; updateCountLength=").append(updateCounts.length)
                .append("; firstExecuteFailedIndex=").append(failedIndex);
        }
        return message.append(']').toString();
    }

    private static String safeSqlState(String sqlState) {
        return sqlState == null || sqlState.matches("[A-Za-z0-9]{5}") ? sqlState : "<invalid>";
    }

    public static String maybeRedact(boolean shouldRedactSensitiveLogs, String msg) {
        return shouldRedactSensitiveLogs ? REDACTED_VALUE : String.valueOf(msg);
    }

    private static final class RedactedBatchUpdateException extends BatchUpdateException {
        private static final long serialVersionUID = 1L;

        RedactedBatchUpdateException(BatchUpdateException failure, Throwable cause) {
            super(
                buildRedactedMessage(failure, failure.getLargeUpdateCounts()),
                safeSqlState(failure.getSQLState()),
                failure.getErrorCode(),
                failure.getLargeUpdateCounts(),
                cause);
        }
    }

    private static final class RedactedSqlException extends SQLException {
        private static final long serialVersionUID = 1L;

        RedactedSqlException(SQLException failure, Throwable cause) {
            super(
                buildRedactedMessage(failure, null),
                safeSqlState(failure.getSQLState()),
                failure.getErrorCode(),
                cause);
        }
    }
}
