package io.automq.connect.aws.redshift.jdbc.sink;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.FieldsMetadata;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinitions;
import io.automq.connect.aws.redshift.jdbc.util.TableId;
import io.automq.connect.aws.redshift.jdbc.util.TableType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class DbStructure {
    private static final Logger log = LoggerFactory.getLogger(DbStructure.class);
    private final DatabaseDialect dbDialect;
    private final TableDefinitions tableDefns;

    public DbStructure(DatabaseDialect dbDialect) {
        this.dbDialect = dbDialect;
        this.tableDefns = new TableDefinitions(dbDialect);
    }

    public boolean createOrAmendIfNecessary(
        JdbcSinkConfig config,
        Connection connection,
        TableId tableId,
        FieldsMetadata fieldsMetadata)
        throws SQLException, TableAlterOrCreateException {
        if (this.tableDefns.get(connection, tableId) == null) {
            try {
                this.create(config, connection, tableId, fieldsMetadata);
            } catch (SQLException cause) {
                log.warn(
                    "Create failed, will attempt amend if table already exists",
                    LogUtil.redactSensitiveData(cause));

                try {
                    TableDefinition newDefn = this.tableDefns.refresh(connection, tableId);
                    if (newDefn == null) {
                        throw cause;
                    }
                } catch (SQLException refreshFailure) {
                    if (refreshFailure != cause) {
                        cause.addSuppressed(refreshFailure);
                    }
                    throw cause;
                } catch (TableAlterOrCreateException failure) {
                    log.warn("Could not refresh table definition", failure);
                    throw failure;
                }
            }
        }

        return this.amendIfNecessary(
            config, connection, tableId, fieldsMetadata, config.maxRetries);
    }

    public TableDefinition tableDefinition(Connection connection, TableId tableId)
        throws SQLException {
        TableDefinition defn = this.tableDefns.get(connection, tableId);
        return defn != null ? defn : this.tableDefns.refresh(connection, tableId);
    }

    void create(
        JdbcSinkConfig config,
        Connection connection,
        TableId tableId,
        FieldsMetadata fieldsMetadata)
        throws SQLException, TableAlterOrCreateException {
        if (!config.autoCreate) {
            throw new TableAlterOrCreateException(
                String.format("Table %s is missing and auto-creation is disabled", tableId));
        } else {
            String sql =
                this.dbDialect.buildCreateTableStatement(
                    tableId, fieldsMetadata.allFields.values());
            log.info("Creating table {}", tableId);
            this.dbDialect.applyDdlStatements(connection, Collections.singletonList(sql));
        }
    }

    boolean amendIfNecessary(
        JdbcSinkConfig config,
        Connection connection,
        TableId tableId,
        FieldsMetadata fieldsMetadata,
        int maxRetries)
        throws SQLException, TableAlterOrCreateException {
        TableDefinition tableDefn = this.tableDefns.get(connection, tableId);
        Set<SinkRecordField> missingFields =
            this.missingFields(fieldsMetadata.allFields.values(), tableDefn.columnNames());
        if (missingFields.isEmpty()) {
            return false;
        } else {
            TableType type = tableDefn.type();
            switch (type) {
                case TABLE:
                    for (SinkRecordField missingField : missingFields) {
                        if (!missingField.isOptional() && missingField.defaultValue() == null) {
                            throw new TableAlterOrCreateException(
                                String.format(
                                    "Cannot ALTER %s %s to add missing field %s, as the"
                                        + " field is not optional and does not have a"
                                        + " default value",
                                    type.jdbcName(), tableId, missingField));
                        }
                    }

                    if (!config.autoEvolve) {
                        throw new TableAlterOrCreateException(
                            String.format(
                                "%s %s is missing fields (%s) and auto-evolution is"
                                    + " disabled",
                                type.capitalized(), tableId, missingFields));
                    } else {
                        List<String> amendTableQueries =
                            this.dbDialect.buildAlterTable(tableId, missingFields);
                        log.info(
                            "Amending table {}, missingFieldCount={}, retriesRemaining={}",
                            tableId,
                            missingFields.size(),
                            maxRetries);

                        try {
                            this.dbDialect.applyDdlStatements(connection, amendTableQueries);
                        } catch (SQLException failure) {
                            if (maxRetries <= 0) {
                                throw new TableAlterOrCreateException(
                                    "Failed to amend table " + tableId,
                                    LogUtil.redactSensitiveData(failure));
                            }

                            log.warn(
                                "Amend failed, re-attempting",
                                LogUtil.redactSensitiveData(failure));
                            this.tableDefns.refresh(connection, tableId);
                            return this.amendIfNecessary(
                                config, connection, tableId, fieldsMetadata, maxRetries - 1);
                        }

                        this.tableDefns.refresh(connection, tableId);
                        return true;
                    }
                case VIEW:
                default:
                    throw new TableAlterOrCreateException(
                        String.format(
                            "%s %s is missing fields (%s) and ALTER %s is unsupported",
                            type.capitalized(), tableId, missingFields, type.jdbcName()));
            }
        }
    }

    Set<SinkRecordField> missingFields(
        Collection<SinkRecordField> fields, Set<String> dbColumnNames) {
        Set<SinkRecordField> missingFields = new HashSet<>();

        for (SinkRecordField field : fields) {
            if (!dbColumnNames.contains(field.name())) {
                log.debug("Found missing field: {}", field);
                missingFields.add(field);
            }
        }

        if (missingFields.isEmpty()) {
            return missingFields;
        } else {
            Set<String> columnNamesLowerCase = new HashSet<>();

            for (String columnName : dbColumnNames) {
                columnNamesLowerCase.add(columnName.toLowerCase());
            }

            if (columnNamesLowerCase.size() != dbColumnNames.size()) {
                log.warn(
                    "Table has column names that differ only by case. Original columns={}",
                    dbColumnNames);
            }

            Set<SinkRecordField> missingFieldsIgnoreCase = new HashSet<>();

            for (SinkRecordField missing : missingFields) {
                if (!columnNamesLowerCase.contains(missing.name().toLowerCase())) {
                    missingFieldsIgnoreCase.add(missing);
                }
            }

            if (missingFieldsIgnoreCase.size() > 0) {
                log.info(
                    "Unable to find fields {} among column names {}",
                    missingFieldsIgnoreCase,
                    dbColumnNames);
            }

            return missingFieldsIgnoreCase;
        }
    }
}
