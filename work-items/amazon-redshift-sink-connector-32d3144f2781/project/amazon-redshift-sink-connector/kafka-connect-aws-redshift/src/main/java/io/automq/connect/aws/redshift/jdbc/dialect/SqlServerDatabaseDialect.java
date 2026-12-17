package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.PreparedStatementBinder;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.FieldsMetadata;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SchemaPair;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.source.ColumnMapping;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.DateTimeUtils;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Schema.Type;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class SqlServerDatabaseDialect extends GenericDatabaseDialect {
    private static final Logger log = LoggerFactory.getLogger(SqlServerDatabaseDialect.class);
    static final int DATETIMEOFFSET = -155;
    private static final String DATE_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSSS ZZZZZ";
    private static final DateTimeFormatter DATE_TIME_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSSS ZZZZZ");
    private static final int MSSQL_2016_VERSION = 13;
    private static final int PRE_MSSQL_2016_VERSION = 12;
    private static String DATETIME = "datetime";
    private boolean verifiedSqlServerTimestamp = false;
    private final boolean jtdsDriver =
        this.jdbcUrlInfo == null ? false : this.jdbcUrlInfo.subprotocol().matches("jtds");

    public SqlServerDatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "[", "]"));
    }

    @Override
    public TableId parseTableIdentifier(String fqn) {
        TableId tableId = super.parseTableIdentifier(fqn);
        return tableId.schemaName() == null
            ? new TableId(tableId.catalogName(), "dbo", tableId.tableName())
            : tableId;
    }

    @Override
    public DatabaseDialect.StatementBinder statementBinder(
        PreparedStatement statement,
        JdbcSinkConfig.PrimaryKeyMode pkMode,
        SchemaPair schemaPair,
        FieldsMetadata fieldsMetadata,
        TableDefinition tableDefinition,
        JdbcSinkConfig.InsertMode insertMode,
        boolean replaceNullWithDefault) {
        return new PreparedStatementBinder(
            this,
            statement,
            pkMode,
            schemaPair,
            fieldsMetadata,
            tableDefinition,
            insertMode,
            replaceNullWithDefault);
    }

    @Override
    public void bindField(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef,
        String fieldName)
        throws SQLException {
        if (value == null) {
            Integer type = this.getSqlTypeForSchema(schema);
            if (type != null) {
                statement.setNull(index, type);
            } else {
                statement.setObject(index, null);
            }
        } else {
            boolean bound = this.maybeBindLogical(statement, index, schema, value);
            if (!bound) {
                bound = this.maybeBindPrimitive(statement, index, schema, value, colDef, fieldName);
            }

            if (!bound) {
                throw new ConnectException("Unsupported source data type: " + schema.type());
            }
        }
    }

    protected boolean maybeBindPrimitive(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef,
        String fieldName)
        throws SQLException {
        if (colDef == null) {
            return super.maybeBindPrimitive(statement, index, schema, value, fieldName);
        } else if (schema.type() == Type.STRING) {
            if (colDef.type() != -16 && colDef.type() != -9 && colDef.type() != -15) {
                return super.maybeBindPrimitive(statement, index, schema, value, fieldName);
            } else {
                statement.setNString(index, (String) value);
                return true;
            }
        } else {
            return super.maybeBindPrimitive(statement, index, schema, value, fieldName);
        }
    }

    public boolean versionWithBreakingDatetimeChange() {
        String jdbcDatabaseMajorVersion = this.jdbcDriverInfo().productVersion().split("\\.")[0];
        int jdbcDatabaseMajorVersionValue = 12;

        try {
            jdbcDatabaseMajorVersionValue = Integer.parseInt(jdbcDatabaseMajorVersion);
        } catch (NumberFormatException failure) {
            log.warn(
                "Could not read SQL Server version, assuming pre-2016 timestamp behavior",
                failure);
        }

        return jdbcDatabaseMajorVersionValue >= 13;
    }

    @Override
    protected boolean useCatalog() {
        return true;
    }

    @Override
    protected String addFieldToSchema(
        ColumnDefinition columnDefn,
        SchemaBuilder builder,
        String fieldName,
        int sqlType,
        boolean optional) {
        switch (sqlType) {
            case -155:
                return super.addFieldToSchema(columnDefn, builder, fieldName, 93, optional);
            default:
                return super.addFieldToSchema(columnDefn, builder, fieldName, sqlType, optional);
        }
    }

    @Override
    protected DatabaseDialect.ColumnConverter columnConverterFor(
        ColumnMapping mapping, ColumnDefinition defn, int col, boolean isJdbc4) {
        switch (defn.type()) {
            case -155:
                if (this.jtdsDriver) {
                    return rs -> this.convertDateTimeOffsetFromString(rs, col);
                }

                return rs -> this.convertDateTimeOffset(rs, col);
            default:
                return super.columnConverterFor(mapping, defn, col, isJdbc4);
        }
    }

    protected Object convertDateTimeOffset(ResultSet rs, int col) throws SQLException {
        return rs.getTimestamp(col, DateTimeUtils.getZoneIdCalendar(this.zoneId()));
    }

    protected Object convertDateTimeOffsetFromString(ResultSet rs, int col) throws SQLException {
        String value = rs.getString(col);
        return value == null ? null : dateTimeOffsetFrom(rs.getString(col), this.zoneId());
    }

    protected static Timestamp dateTimeOffsetFrom(String value, ZoneId zoneId) {
        ZonedDateTime zdt = ZonedDateTime.parse(value, DATE_TIME_FORMATTER);
        zdt = zdt.withZoneSameInstant(zoneId);
        return Timestamp.from(zdt.toInstant());
    }

    @Override
    protected Integer getSqlTypeForSchema(Schema schema) {
        return schema.type() == Type.BYTES ? -3 : null;
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            switch (field.schemaName()) {
                case "org.apache.kafka.connect.data.Decimal":
                    return "decimal(38," + decimalScaleOf(field) + ")";
                case "org.apache.kafka.connect.data.Date":
                    return "date";
                case "org.apache.kafka.connect.data.Time":
                    return "time";
                case "org.apache.kafka.connect.data.Timestamp":
                    return "datetime2";
            }
        }

        switch (field.schemaType()) {
            case INT8:
                return "tinyint";
            case INT16:
                return "smallint";
            case INT32:
                return "int";
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "datetime2";
                }

                return "bigint";
            case FLOAT32:
                return "real";
            case FLOAT64:
                return "float";
            case BOOLEAN:
                return "bit";
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "datetime2";
                } else {
                    if (field.isPrimaryKey()) {
                        return "varchar(900)";
                    }

                    return "varchar(max)";
                }
            case BYTES:
                return "varbinary(max)";
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public String buildDropTableStatement(TableId table, DropOptions options) {
        ExpressionBuilder builder = this.expressionBuilder();
        if (options.ifExists()) {
            builder.append("IF OBJECT_ID('");
            builder.append(table);
            builder.append(", 'U') IS NOT NULL");
        }

        builder.append("DROP TABLE ");
        builder.append(table);
        if (options.cascade()) {
            builder.append(" CASCADE");
        }

        return builder.toString();
    }

    @Override
    public List<String> buildAlterTable(TableId table, Collection<SinkRecordField> fields) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("ALTER TABLE ");
        builder.append(table);
        builder.append(" ADD");
        this.writeColumnsSpec(builder, fields);
        return Collections.singletonList(builder.toString());
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("merge into ");
        builder.append(table);
        if (((JdbcSinkConfig) this.config).useHoldlockInMerge) {
            builder.append(" with (HOLDLOCK)");
        }

        builder.append(" AS target using (select ");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(ExpressionBuilder.columnNamesWithPrefix("? AS "))
            .of(keyColumns, nonKeyColumns);
        builder.append(") AS incoming on (");
        builder.appendList().delimitedBy(" and ").transformedBy(this::transformAs).of(keyColumns);
        builder.append(")");
        if (nonKeyColumns != null && !nonKeyColumns.isEmpty()) {
            builder.append(" when matched then update set ");
            builder.appendList()
                .delimitedBy(",")
                .transformedBy(this::transformUpdate)
                .of(nonKeyColumns);
        }

        builder.append(" when not matched then insert (");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(nonKeyColumns, keyColumns);
        builder.append(") values (");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNamesWithPrefix("incoming."))
            .of(nonKeyColumns, keyColumns);
        builder.append(");");
        return builder.toString();
    }

    @Override
    public void validateSpecificColumnTypes(ResultSetMetaData rsMetadata, List<ColumnId> columns)
        throws ConnectException {
        List<ColumnId> timestampColumns = columns;
        if (!this.verifiedSqlServerTimestamp) {
            if (this.versionWithBreakingDatetimeChange()) {
                try {
                    for (int i = 0; i < rsMetadata.getColumnCount(); i++) {
                        if (rsMetadata.getColumnTypeName(i + 1).equals(DATETIME)) {
                            for (ColumnId id : timestampColumns) {
                                if (id.name().equals(rsMetadata.getColumnName(i + 1))) {
                                    throw new ConnectException(
                                        "A DATETIME column is configured for"
                                            + " timestamp.column.name with Sql Server. DATETIME"
                                            + " is not supported. Use DATETIME2 instead.");
                                }
                            }
                        }
                    }
                } catch (SQLException failure) {
                    throw new ConnectException(
                        "Failed to get table meta datawhile verifying Timestamp column type:",
                        failure);
                }
            }

            this.verifiedSqlServerTimestamp = true;
        }
    }

    @Override
    public List<TableId> tableIds(Connection conn) throws SQLException {
        DatabaseMetaData metadata = conn.getMetaData();
        String[] tableTypes = this.tableTypes(metadata, this.tableTypes);
        String tableTypeDisplay = this.displayableTableTypes(tableTypes, ", ");
        log.debug("Using {} dialect to get {}", this, tableTypeDisplay);
        List<TableId> tableIds = new ArrayList<>();

        try (ResultSet rs =
            metadata.getTables(this.catalogPattern(), this.schemaPattern(), "%", tableTypes)) {
            while (rs.next()) {
                String catalogName = rs.getString(1);
                String schemaName = rs.getString(2);
                String tableName = rs.getString(3);
                TableId tableId = new TableId(catalogName, schemaName, tableName);
                if (this.includeTable(tableId)) {
                    tableIds.add(tableId);
                }
            }
        }

        if (this.tableTypes.stream().anyMatch("SYNONYM"::equalsIgnoreCase)) {
            String synonymQuery =
                "SELECT DB_NAME() as catalog_name, SCHEMA_NAME(schema_id) as schema_name, name"
                    + " as synonym_name FROM sys.synonyms";

            try (Statement stmt = conn.createStatement();
                ResultSet synonymRs = stmt.executeQuery(synonymQuery);) {
                while (synonymRs.next()) {
                    String catalogName = synonymRs.getString(1);
                    String schemaName = synonymRs.getString(2);
                    String synonymName = synonymRs.getString(3);
                    TableId tableId = new TableId(catalogName, schemaName, synonymName);
                    if (this.includeTable(tableId)) {
                        tableIds.add(tableId);
                    }
                }
            }
        }

        log.debug(
            "Used {} dialect to find {} {}",
            new Object[]{this, tableIds.size(), tableTypeDisplay});
        return tableIds;
    }

    @Override
    protected ColumnDefinition columnDefinition(
        ResultSet resultSet,
        ColumnId id,
        int jdbcType,
        String typeName,
        String classNameForType,
        ColumnDefinition.Nullability nullability,
        ColumnDefinition.Mutability mutability,
        int precision,
        int scale,
        Boolean signedNumbers,
        Integer displaySize,
        Boolean autoIncremented,
        Boolean caseSensitive,
        Boolean searchable,
        Boolean currency,
        Boolean isPrimaryKey) {
        try {
            String isAutoIncremented = resultSet.getString(22);
            if ("yes".equalsIgnoreCase(isAutoIncremented)) {
                autoIncremented = Boolean.TRUE;
            } else if ("no".equalsIgnoreCase(isAutoIncremented)) {
                autoIncremented = Boolean.FALSE;
            }
        } catch (SQLException failure) {
            log.warn("Unable to get auto incrementing column information", failure);
        }

        return super.columnDefinition(
            resultSet,
            id,
            jdbcType,
            typeName,
            classNameForType,
            nullability,
            mutability,
            precision,
            scale,
            signedNumbers,
            displaySize,
            autoIncremented,
            caseSensitive,
            searchable,
            currency,
            isPrimaryKey);
    }

    private void transformAs(ExpressionBuilder builder, ColumnId col) {
        builder.append("target.")
            .appendColumnName(col.name())
            .append("=incoming.")
            .appendColumnName(col.name());
    }

    private void transformUpdate(ExpressionBuilder builder, ColumnId col) {
        builder.appendColumnName(col.name()).append("=incoming.").appendColumnName(col.name());
    }

    @Override
    protected String sanitizedUrl(String url) {
        return super.sanitizedUrl(url)
            .replaceAll("(?i)(;password=)[^;]*", "$1****")
            .replaceAll("(?i)(;keyStoreSecret=)[^;]*", "$1****")
            .replaceAll("(?i)(;gsscredential=)[^;]*", "$1****");
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        try (PreparedStatement stmt =
            connection.prepareStatement(
                "SELECT PARSENAME(s.base_object_name, 1) AS TABLE_NAME FROM sys.synonyms s"
                    + " WHERE s.name = ?")) {
            String tableName = this.parseTableIdentifier(synonymName).tableName();
            stmt.setString(1, tableName.toUpperCase());
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getString("TABLE_NAME");
            }
        }

        return null;
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(
                SqlServerDatabaseDialect.class.getSimpleName(),
                "microsoft:sqlserver",
                "sqlserver",
                "jtds:sqlserver");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new SqlServerDatabaseDialect(config);
        }
    }
}
