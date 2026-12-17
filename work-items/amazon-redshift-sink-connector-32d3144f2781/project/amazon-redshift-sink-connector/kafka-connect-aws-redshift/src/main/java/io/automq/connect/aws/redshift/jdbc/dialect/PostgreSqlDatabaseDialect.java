package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.source.ColumnMapping;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Schema.Type;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class PostgreSqlDatabaseDialect extends GenericDatabaseDialect {
    private static final Logger log = LoggerFactory.getLogger(PostgreSqlDatabaseDialect.class);
    volatile int maxIdentifierLength = 0;
    static final String JSON_TYPE_NAME = "json";
    static final String JSONB_TYPE_NAME = "jsonb";
    static final String UUID_TYPE_NAME = "uuid";
    private static final Set<String> CAST_TYPES =
        Collections.unmodifiableSet(new HashSet<>(Arrays.asList("json", "jsonb", "uuid")));

    public PostgreSqlDatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "\"", "\""));
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        throw new SQLException("PostgreSQL does not support synonyms. Please use views instead.");
    }

    @Override
    public Connection getConnection() throws SQLException {
        Connection result = super.getConnection();
        synchronized (this) {
            if (this.maxIdentifierLength <= 0) {
                this.maxIdentifierLength = computeMaxIdentifierLength(result);
            }

            return result;
        }
    }

    static int computeMaxIdentifierLength(Connection connection) {
        String warningMessage =
            "Unable to query database for maximum table name length; the connector may fail to"
                + " write to tables with long names";
        String nameLengthQuery = "SELECT length(repeat('1234567890', 1000)::NAME);";

        int result;
        try (ResultSet rs = connection.createStatement().executeQuery(nameLengthQuery)) {
            if (rs.next()) {
                result = rs.getInt(1);
                if (result <= 0) {
                    log.warn(
                        "Cannot accommodate maximum table name length of {} as it is not"
                            + " positive; table name truncation will be disabled, and the"
                            + " connector may fail to write to tables with long names",
                        result);
                    result = Integer.MAX_VALUE;
                } else {
                    log.info("Maximum table name length for database is {} bytes", result);
                }
            } else {
                log.warn(warningMessage);
                result = Integer.MAX_VALUE;
            }
        } catch (SQLException failure) {
            log.warn(warningMessage, LogUtil.redactSensitiveData(failure));
            result = Integer.MAX_VALUE;
        }

        return result;
    }

    @Override
    public TableId parseTableIdentifier(String fqn) {
        TableId result = super.parseTableIdentifier(fqn);
        if (this.maxIdentifierLength > 0
            && result.tableName().length() > this.maxIdentifierLength) {
            String newTableName = result.tableName().substring(0, this.maxIdentifierLength);
            log.debug(
                "Truncating table name from {} to {} in order to respect maximum name length",
                result.tableName(),
                newTableName);
            result = new TableId(result.catalogName(), result.schemaName(), newTableName);
        }

        if (this.quoteSqlIdentifiers == QuoteMethod.NEVER) {
            result =
                new TableId(
                    result.catalogName(),
                    result.schemaName(),
                    result.tableName().toLowerCase());
        }

        return result;
    }

    @Override
    protected void initializePreparedStatement(PreparedStatement stmt) throws SQLException {
        super.initializePreparedStatement(stmt);
        log.trace("Initializing prepared statement fetch direction to FETCH_FORWARD");
        stmt.setFetchDirection(1000);
    }

    @Override
    public String addFieldToSchema(ColumnDefinition columnDefn, SchemaBuilder builder) {
        String fieldName = this.fieldNameFor(columnDefn);
        switch (columnDefn.type()) {
            case -7:
                boolean optional = columnDefn.isOptional();
                int numBits = columnDefn.precision();
                Schema schema;
                if (numBits <= 1) {
                    schema = optional ? Schema.OPTIONAL_BOOLEAN_SCHEMA : Schema.BOOLEAN_SCHEMA;
                } else if (numBits <= 8) {
                    schema = optional ? Schema.OPTIONAL_INT8_SCHEMA : Schema.INT8_SCHEMA;
                } else {
                    schema = optional ? Schema.OPTIONAL_BYTES_SCHEMA : Schema.BYTES_SCHEMA;
                }

                builder.field(fieldName, schema);
                return fieldName;
            case 1111:
                if (this.isJsonType(columnDefn)) {
                    builder.field(
                        fieldName,
                        columnDefn.isOptional()
                            ? Schema.OPTIONAL_STRING_SCHEMA
                            : Schema.STRING_SCHEMA);
                    return fieldName;
                } else if (UUID.class.getName().equals(columnDefn.classNameForType())) {
                    builder.field(
                        fieldName,
                        columnDefn.isOptional()
                            ? Schema.OPTIONAL_STRING_SCHEMA
                            : Schema.STRING_SCHEMA);
                    return fieldName;
                }
                break;
        }
        return super.addFieldToSchema(columnDefn, builder);
    }

    @Override
    protected DatabaseDialect.ColumnConverter columnConverterFor(
        ColumnMapping mapping, ColumnDefinition defn, int col, boolean isJdbc4) {
        ColumnDefinition columnDefn = mapping.columnDefn();
        switch (columnDefn.type()) {
            case -7:
                int numBits = columnDefn.precision();
                if (numBits <= 1) {
                    return rs -> rs.getBoolean(col);
                } else {
                    if (numBits <= 8) {
                        return rs -> rs.getByte(col);
                    }

                    return rs -> rs.getBytes(col);
                }
            case 1111:
                if (this.isJsonType(columnDefn)) {
                    return rs -> rs.getString(col);
                } else if (UUID.class.getName().equals(columnDefn.classNameForType())) {
                    return rs -> rs.getString(col);
                }
                break;
        }
        return super.columnConverterFor(mapping, defn, col, isJdbc4);
    }

    protected boolean isJsonType(ColumnDefinition columnDefn) {
        String typeName = columnDefn.typeName();
        return "json".equalsIgnoreCase(typeName) || "jsonb".equalsIgnoreCase(typeName);
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            String childField = field.schemaName();
            switch (childField) {
                case "org.apache.kafka.connect.data.Decimal":
                    return "DECIMAL";
                case "org.apache.kafka.connect.data.Date":
                    return "DATE";
                case "org.apache.kafka.connect.data.Time":
                    return "TIME";
                case "org.apache.kafka.connect.data.Timestamp":
                    return "TIMESTAMP";
            }
        }

        switch (field.schemaType()) {
            case INT8:
            case INT16:
                return "SMALLINT";
            case INT32:
                return "INT";
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "TIMESTAMP";
                }

                return "BIGINT";
            case FLOAT32:
                return "REAL";
            case FLOAT64:
                return "DOUBLE PRECISION";
            case BOOLEAN:
                return "BOOLEAN";
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "TIMESTAMP";
                }

                return "TEXT";
            case BYTES:
                return "BYTEA";
            case ARRAY:
                SinkRecordField childField =
                    new SinkRecordField(
                        field.schema().valueSchema(), field.name(), field.isPrimaryKey());
                return this.getSqlType(childField) + "[]";
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public String buildInsertStatement(
        TableId table,
        Collection<ColumnId> keyColumns,
        Collection<ColumnId> nonKeyColumns,
        TableDefinition definition) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("INSERT INTO ");
        builder.append(table);
        builder.append(" (");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns, nonKeyColumns);
        builder.append(") VALUES (");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(this.columnValueVariables(definition))
            .of(keyColumns, nonKeyColumns);
        builder.append(")");
        return builder.toString();
    }

    @Override
    public String buildUpdateStatement(
        TableId table,
        Collection<ColumnId> keyColumns,
        Collection<ColumnId> nonKeyColumns,
        TableDefinition definition) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("UPDATE ");
        builder.append(table);
        builder.append(" SET ");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(this.columnNamesWithValueVariables(definition))
            .of(nonKeyColumns);
        if (!keyColumns.isEmpty()) {
            builder.append(" WHERE ");
            builder.appendList()
                .delimitedBy(" AND ")
                .transformedBy(ExpressionBuilder.columnNamesWith(" = ?"))
                .of(keyColumns);
        }

        return builder.toString();
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table,
        Collection<ColumnId> keyColumns,
        Collection<ColumnId> nonKeyColumns,
        TableDefinition definition) {
        ExpressionBuilder.Transform<ColumnId> transform =
            (builderx, col) ->
                builderx.appendColumnName(col.name())
                    .append("=EXCLUDED.")
                    .appendColumnName(col.name());
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("INSERT INTO ");
        builder.append(table);
        builder.append(" (");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns, nonKeyColumns);
        builder.append(") VALUES (");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(this.columnValueVariables(definition))
            .of(keyColumns, nonKeyColumns);
        builder.append(") ON CONFLICT (");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns);
        if (nonKeyColumns.isEmpty()) {
            builder.append(") DO NOTHING");
        } else {
            builder.append(") DO UPDATE SET ");
            builder.appendList().delimitedBy(",").transformedBy(transform).of(nonKeyColumns);
        }

        return builder.toString();
    }

    @Override
    protected ExpressionBuilder.StringLiteralEscaping stringLiteralEscaping() {
        return ExpressionBuilder.StringLiteralEscaping.ESCAPE_STRING_SYNTAX;
    }

    @Override
    protected void formatColumnValue(
        ExpressionBuilder builder,
        String schemaName,
        Map<String, String> schemaParameters,
        Type type,
        Object value) {
        if (schemaName == null) {
            switch (type) {
                case BOOLEAN:
                    builder.append((Boolean) value ? "TRUE" : "FALSE");
                    return;
                case ARRAY:
                    this.formatArrayValue(builder, value);
                    return;
            }
        }

        super.formatColumnValue(builder, schemaName, schemaParameters, type, value);
    }

    private void formatArrayValue(ExpressionBuilder builder, Object value) {
        if (value == null) {
            builder.append("NULL");
        } else {
            builder.append("ARRAY[");
            if (value instanceof Collection) {
                Collection<?> valueCollection = (Collection<?>) value;
                builder.appendList()
                    .delimitedBy(",")
                    .transformedBy(PostgreSqlDatabaseDialect::formatArrayItem)
                    .of((Iterable<? extends Object>) valueCollection);
                builder.append("]");
            } else {
                throw new ConnectException(
                    "Unsupported type for array value: " + value.getClass().getName());
            }
        }
    }

    private static void formatArrayItem(ExpressionBuilder builder, Object item) {
        if (item == null) {
            builder.append("NULL");
        } else if (item instanceof String) {
            builder.appendStringQuoted(item);
        } else if (item instanceof Number) {
            builder.append(item.toString());
        } else {
            if (!(item instanceof Boolean)) {
                throw new ConnectException(
                    "Unsupported type for array item: " + item.getClass().getName());
            }

            builder.append((Boolean) item ? "TRUE" : "FALSE");
        }
    }

    @Override
    protected boolean maybeBindPrimitive(
        PreparedStatement statement, int index, Schema schema, Object value, String fieldName)
        throws SQLException {
        switch (schema.type()) {
            case ARRAY:
                Class<?> valueClass = value.getClass();
                Collection<?> valueCollection;
                if (Collection.class.isAssignableFrom(valueClass)) {
                    valueCollection = (Collection<?>) value;
                } else {
                    if (!valueClass.isArray()) {
                        throw new DataException(
                            String.format(
                                "Type '%s' is not supported for Array.",
                                valueClass.getName()));
                    }

                    valueCollection = Arrays.asList((Object[]) value);
                }

                Object newValue = switch (schema.valueSchema().type()) {
                    case INT8 -> valueCollection.stream().map(o -> ((Byte) o).shortValue()).toArray(Short[]::new);
                    case INT16 -> valueCollection.toArray(Short[]::new);
                    case INT32 -> valueCollection.toArray(Integer[]::new);
                    case INT64 -> valueCollection.toArray(Long[]::new);
                    case FLOAT32 -> valueCollection.toArray(Float[]::new);
                    case FLOAT64 -> valueCollection.toArray(Double[]::new);
                    case BOOLEAN -> valueCollection.toArray(Boolean[]::new);
                    case STRING -> valueCollection.toArray(String[]::new);
                    default -> null;
                };

                if (newValue != null) {
                    statement.setObject(index, newValue, 2003);
                    return true;
                }
                break;
        }
        return super.maybeBindPrimitive(statement, index, schema, value, fieldName);
    }

    protected ExpressionBuilder.Transform<ColumnId> columnNamesWithValueVariables(
        TableDefinition defn) {
        return (builder, columnId) -> {
            builder.appendColumnName(columnId.name());
            builder.append(" = ?");
            builder.append(this.valueTypeCast(defn, columnId));
        };
    }

    protected ExpressionBuilder.Transform<ColumnId> columnValueVariables(TableDefinition defn) {
        return (builder, columnId) -> {
            builder.append("?");
            builder.append(this.valueTypeCast(defn, columnId));
        };
    }

    protected String valueTypeCast(TableDefinition tableDefn, ColumnId columnId) {
        if (tableDefn != null) {
            ColumnDefinition defn = tableDefn.definitionForColumn(columnId.name());
            if (defn != null) {
                String typeName = defn.typeName();
                if (typeName != null) {
                    typeName = typeName.toLowerCase();
                    if (CAST_TYPES.contains(typeName)) {
                        return "::" + typeName;
                    }
                }
            }
        }

        return "";
    }

    @Override
    protected int decimalScale(ColumnDefinition defn) {
        if (defn.scale() == -127) {
            return 127;
        } else {
            if (defn.precision() == 0) {
                if (defn.scale() == 0) {
                    log.debug(
                        "Column {} does not appear to have a fixed scale defined; defaulting to"
                            + " {}",
                        defn.id(),
                        127);
                    return 127;
                }

                log.warn(
                    "Column {} has a precision of zero, but a non-zero scale of {}",
                    defn.id(),
                    defn.scale());
            }

            return defn.scale();
        }
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(PostgreSqlDatabaseDialect.class.getSimpleName(), "postgresql");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new PostgreSqlDatabaseDialect(config);
        }
    }
}
