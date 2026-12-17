package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

abstract class TableQuerier implements Comparable<TableQuerier> {
    private final Logger log = LoggerFactory.getLogger(TableQuerier.class);
    protected final DatabaseDialect dialect;
    protected final TableQuerier.QueryMode mode;
    protected final String query;
    protected final String topicPrefix;
    protected final TableId tableId;
    protected final String suffix;
    protected long lastUpdate;
    protected Connection db;
    protected PreparedStatement stmt;
    protected ResultSet resultSet;
    protected SchemaMapping schemaMapping;
    private String loggedQueryString;
    private int attemptedRetries;

    public TableQuerier(
        DatabaseDialect dialect,
        TableQuerier.QueryMode mode,
        String nameOrQuery,
        String topicPrefix,
        String suffix) {
        this.dialect = dialect;
        this.mode = mode;
        this.tableId =
            mode.equals(TableQuerier.QueryMode.TABLE)
                ? dialect.parseTableIdentifier(nameOrQuery)
                : null;
        this.query = mode.equals(TableQuerier.QueryMode.QUERY) ? nameOrQuery : null;
        this.topicPrefix = topicPrefix;
        this.lastUpdate = 0L;
        this.suffix = suffix;
        this.attemptedRetries = 0;
    }

    public long getLastUpdate() {
        return this.lastUpdate;
    }

    public PreparedStatement getOrCreatePreparedStatement(Connection db) throws SQLException {
        if (this.stmt != null) {
            return this.stmt;
        } else {
            this.createPreparedStatement(db);
            return this.stmt;
        }
    }

    protected abstract void createPreparedStatement(Connection connection) throws SQLException;

    public boolean querying() {
        return this.resultSet != null;
    }

    public void maybeStartQuery(Connection db) throws SQLException {
        if (this.resultSet == null) {
            this.db = db;
            this.stmt = this.getOrCreatePreparedStatement(db);
            this.resultSet = this.executeQuery();
            String schemaName = this.tableId != null ? this.tableId.tableName() : null;
            this.schemaMapping =
                SchemaMapping.create(schemaName, this.resultSet.getMetaData(), this.dialect);
        } else {
            this.log.trace(
                "Current ResultSet {} isn't null. Continuing to seek.",
                this.resultSet.hashCode());
        }

        this.log.trace("Prepared statement created.");
    }

    protected abstract ResultSet executeQuery() throws SQLException;

    public boolean next() throws SQLException {
        return this.resultSet.next();
    }

    public abstract SourceRecord extractRecord() throws SQLException;

    public void reset(long now, boolean resetOffset) {
        this.closeResultSetQuietly();
        this.closeStatementQuietly();
        this.releaseLocksQuietly();
        this.schemaMapping = null;
        this.lastUpdate = now;
    }

    public int getAttemptedRetryCount() {
        return this.attemptedRetries;
    }

    public void incrementRetryCount() {
        this.attemptedRetries++;
    }

    public void resetRetryCount() {
        this.attemptedRetries = 0;
    }

    private void releaseLocksQuietly() {
        if (this.db != null) {
            try {
                this.db.commit();
            } catch (SQLException failure) {
                this.log.warn("Error while committing read transaction", failure);
            }
        }

        this.db = null;
    }

    private void closeStatementQuietly() {
        if (this.stmt != null) {
            try {
                this.stmt.close();
            } catch (SQLException ignored) {
            }
        }

        this.stmt = null;
    }

    private void closeResultSetQuietly() {
        if (this.resultSet != null) {
            try {
                this.resultSet.close();
            } catch (SQLException ignored) {
            }
        }

        this.resultSet = null;
    }

    protected void addSuffixIfPresent(ExpressionBuilder builder) {
        if (!this.suffix.isEmpty()) {
            builder.append(" ").append(this.suffix);
        }
    }

    protected void recordQuery(String query) {
        if (query != null && !query.equals(this.loggedQueryString)) {
            this.log.info("Begin using SQL query: {}", query);
            this.loggedQueryString = query;
        }
    }

    public int compareTo(TableQuerier other) {
        if (this.lastUpdate < other.lastUpdate) {
            return -1;
        } else {
            return this.lastUpdate > other.lastUpdate ? 1 : this.tableId.compareTo(other.tableId);
        }
    }

    public static enum QueryMode {
        TABLE,
        QUERY;
    }
}
