package io.automq.connect.databricks.deltalake.util;

import java.util.IdentityHashMap;
import java.util.Map;

public final class SafeExceptionTrace {
    private SafeExceptionTrace() {
    }

    /** Preserves stack frames and nested failures without exposing JDBC or credential messages. */
    public static Throwable of(Throwable exception) {
        return copy(exception, new IdentityHashMap<>());
    }

    private static Throwable copy(Throwable exception, Map<Throwable, Throwable> seen) {
        Throwable existing = seen.get(exception);
        if (existing != null) {
            return existing;
        }
        Throwable trace = new RuntimeException(exception.getClass().getName());
        seen.put(exception, trace);
        trace.setStackTrace(exception.getStackTrace());
        if (exception.getCause() != null) {
            trace.initCause(copy(exception.getCause(), seen));
        }
        for (Throwable suppressed : exception.getSuppressed()) {
            trace.addSuppressed(copy(suppressed, seen));
        }
        return trace;
    }
}
