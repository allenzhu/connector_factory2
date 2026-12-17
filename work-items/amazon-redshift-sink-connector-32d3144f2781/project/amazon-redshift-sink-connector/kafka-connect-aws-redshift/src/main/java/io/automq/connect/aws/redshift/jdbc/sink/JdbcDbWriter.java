package io.automq.connect.aws.redshift.jdbc.sink;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.CachedConnectionProvider;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

public class JdbcDbWriter {
    private static final Logger log = LoggerFactory.getLogger(JdbcDbWriter.class);
    private final JdbcSinkConfig config;
    private final DatabaseDialect dbDialect;
    private final DbStructure dbStructure;
    final CachedConnectionProvider cachedConnectionProvider;

    JdbcDbWriter(JdbcSinkConfig config, DatabaseDialect dbDialect, DbStructure dbStructure) {
        this.config = config;
        this.dbDialect = dbDialect;
        this.dbStructure = dbStructure;
        this.cachedConnectionProvider =
            this.connectionProvider(config.connectionAttempts, config.connectionBackoffMs);
    }

    protected CachedConnectionProvider connectionProvider(int maxConnAttempts, long retryBackoff) {
        return new CachedConnectionProvider(this.dbDialect, maxConnAttempts, retryBackoff) {
            @Override
            protected void onConnect(Connection connection) throws SQLException {
                JdbcDbWriter.log.info("JdbcDbWriter Connected");
                connection.setAutoCommit(false);
            }
        };
    }

    void write(Collection<SinkRecord> records) throws SQLException, TableAlterOrCreateException {
        Connection connection = this.cachedConnectionProvider.getConnection();
        String schemaName = this.getSchemaSafe(connection).orElse(null);
        String catalogName = this.getCatalogSafe(connection).orElse(null);

        try {
            Map<TableId, BufferedRecords> bufferByTable = new HashMap<>();

            for (SinkRecord record : records) {
                TableId tableId = this.destinationTable(record.topic(), schemaName, catalogName);
                BufferedRecords buffer = bufferByTable.get(tableId);
                if (buffer == null) {
                    buffer =
                        new BufferedRecords(
                            this.config,
                            tableId,
                            this.dbDialect,
                            this.dbStructure,
                            connection);
                    bufferByTable.put(tableId, buffer);
                }

                buffer.add(record);
            }

            for (Entry<TableId, BufferedRecords> entry : bufferByTable.entrySet()) {
                TableId tableId = entry.getKey();
                BufferedRecords buffer = entry.getValue();
                log.debug("Flushing records in JDBC Writer for table ID: {}", tableId);
                buffer.flush();
                buffer.close();
            }

            log.trace("Committing transaction");
            connection.commit();
        } catch (SQLException failure) {
            SQLException writeException = LogUtil.redactSensitiveData(failure);
            this.rollback(connection, writeException);
            throw writeException;
        } catch (TableAlterOrCreateException failure) {
            this.rollback(connection, failure);
            throw failure;
        }

        log.info("Completed write operation for {} records to the database", records.size());
    }

    private void rollback(Connection connection, Throwable writeException) {
        log.error("Error during write operation. Attempting rollback.", writeException);

        try {
            connection.rollback();
            log.info("Successfully rolled back transaction");
        } catch (SQLException failure) {
            SQLException rollbackException = LogUtil.redactSensitiveData(failure);
            log.error("Failed to rollback transaction", rollbackException);
            writeException.addSuppressed(rollbackException);
        }
    }

    void closeQuietly() {
        this.cachedConnectionProvider.close();
    }

    TableId destinationTable(String topic, String schemaName, String catalogName) {
        String tableName = this.config.tableNameFormat.replace("${topic}", topic);
        if (tableName.isEmpty()) {
            throw new ConnectException(
                String.format(
                    "Destination table name for topic '%s' is empty using the format string"
                        + " '%s'",
                    topic, this.config.tableNameFormat));
        } else {
            TableId parsedTableId = this.dbDialect.parseTableIdentifier(tableName);
            String finalCatalogName =
                parsedTableId.catalogName() != null ? parsedTableId.catalogName() : catalogName;
            String finalSchemaName =
                parsedTableId.schemaName() != null ? parsedTableId.schemaName() : schemaName;
            return new TableId(finalCatalogName, finalSchemaName, parsedTableId.tableName());
        }
    }

    private Optional<String> getSchemaSafe(Connection connection) throws SQLException {
        try {
            return Optional.ofNullable(connection.getSchema());
        } catch (SQLException | AbstractMethodError failure) {
            log.warn("Failed to get schema", LogUtil.redactSensitiveData(failure));
            return Optional.empty();
        } catch (IllegalStateException | NullPointerException failure) {
            log.warn("Failed to get schema, connection is broken", failure);
            throw new SQLException("Failed to get schema from the database connection", failure);
        }
    }

    private Optional<String> getCatalogSafe(Connection connection) throws SQLException {
        try {
            return Optional.ofNullable(connection.getCatalog());
        } catch (SQLException | AbstractMethodError failure) {
            log.warn("Failed to get catalog", LogUtil.redactSensitiveData(failure));
            return Optional.empty();
        } catch (IllegalStateException | NullPointerException failure) {
            log.warn("Failed to get catalog, connection is broken", failure);
            throw new SQLException("Failed to get catalog from the database connection", failure);
        }
    }
}
