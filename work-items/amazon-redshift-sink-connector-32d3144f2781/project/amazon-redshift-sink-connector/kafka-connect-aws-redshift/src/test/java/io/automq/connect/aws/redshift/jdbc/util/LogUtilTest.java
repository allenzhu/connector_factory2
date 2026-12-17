package io.automq.connect.aws.redshift.jdbc.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

class LogUtilTest {
    private final String marker = UUID.randomUUID().toString();

    @Test
    void preservesNestedAndSuppressedTracesWithoutRenderingDriverMessages() {
        var network = new IOException(marker);
        var batch = new BatchUpdateException(marker, "40001", 7, new int[]{1, Statement.EXECUTE_FAILED}, network);
        var rollback = new SQLException(marker, "08006", 9);
        batch.addSuppressed(rollback);
        var failure = new SQLException(marker, "HY000", 12, batch);
        failure.setNextException(batch);

        var safe = LogUtil.redactSensitiveData(failure);
        assertNotNull(safe.getCause());
        assertSame(safe.getCause(), safe.getNextException());
        assertArrayEquals(failure.getStackTrace(), safe.getStackTrace());
        assertArrayEquals(batch.getStackTrace(), safe.getCause().getStackTrace());
        assertArrayEquals(network.getStackTrace(), safe.getCause().getCause().getStackTrace());
        assertArrayEquals(rollback.getStackTrace(), safe.getCause().getSuppressed()[0].getStackTrace());
        assertArrayEquals(batch.getUpdateCounts(), ((BatchUpdateException) safe.getCause()).getUpdateCounts());
        var output = new StringWriter();
        safe.printStackTrace(new PrintWriter(output));
        String trace = output.toString();
        assertFalse(trace.contains(marker));
        assertTrue(trace.contains(IOException.class.getName()));
        assertTrue(trace.contains("SQLState=40001"));
        assertTrue(trace.contains("SQLState=08006"));
        assertTrue(trace.contains("firstExecuteFailedIndex=1"));
        assertSame(safe, LogUtil.redactSensitiveData(safe));
        assertEquals(marker, network.getMessage());
    }

    @Test
    void sanitizesNestedDiagnosticsWhenTheCausePointsBackToTheRoot() {
        var network = new IOException(marker);
        var failure = new SQLException(marker, marker, 42, network);
        network.initCause(failure);
        var safe = LogUtil.redactSensitiveData(failure);
        assertNotNull(safe.getCause());
        assertArrayEquals(network.getStackTrace(), safe.getCause().getStackTrace());
        assertFalse(safe.toString().contains(marker));
        assertFalse(safe.getCause().toString().contains(marker));
    }

    @Test
    void keepsJdbcNextFailureVisibleInPrintedTraceAndProtectsInvalidSqlState() {
        var failure = new SQLException(marker, marker, 42);
        var next = new SQLException(marker, "08006", 11);
        failure.setNextException(next);

        var safe = LogUtil.redactSensitiveData(failure);
        assertArrayEquals(next.getStackTrace(), safe.getNextException().getStackTrace());
        assertEquals("<invalid>", safe.getSQLState());
        var output = new StringWriter();
        safe.printStackTrace(new PrintWriter(output));
        assertTrue(output.toString().contains("SQLState=08006"));
        assertFalse(output.toString().contains(marker));
    }
}
