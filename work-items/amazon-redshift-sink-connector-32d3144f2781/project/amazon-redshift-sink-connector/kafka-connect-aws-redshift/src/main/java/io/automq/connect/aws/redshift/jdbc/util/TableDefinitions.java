package io.automq.connect.aws.redshift.jdbc.util;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

public class TableDefinitions {
    private static final Logger log = LoggerFactory.getLogger(TableDefinitions.class);
    private final Map<TableId, TableDefinition> cache = new HashMap<>();
    private final DatabaseDialect dialect;

    public TableDefinitions(DatabaseDialect dialect) {
        this.dialect = dialect;
    }

    public TableDefinition get(Connection connection, TableId tableId) throws SQLException {
        TableDefinition dbTable = this.cache.get(tableId);
        if (dbTable == null && this.dialect.tableExists(connection, tableId)) {
            dbTable = this.dialect.describeTable(connection, tableId);
            if (dbTable != null) {
                log.info("Setting metadata for table {} to {}", tableId, dbTable);
                this.cache.put(tableId, dbTable);
            }
        }

        return dbTable;
    }

    public TableDefinition refresh(Connection connection, TableId tableId) throws SQLException {
        TableDefinition dbTable = this.dialect.describeTable(connection, tableId);
        if (dbTable != null) {
            log.info("Refreshing metadata for table {} to {}", tableId, dbTable);
            this.cache.put(dbTable.id(), dbTable);
        } else {
            log.warn("Failed to refresh metadata for table {}", tableId);
        }

        return dbTable;
    }
}
