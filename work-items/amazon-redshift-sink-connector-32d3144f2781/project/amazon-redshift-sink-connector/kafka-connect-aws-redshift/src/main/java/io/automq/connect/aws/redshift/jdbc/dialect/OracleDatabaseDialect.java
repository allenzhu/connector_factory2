package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.PreparedStatementBinder;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.FieldsMetadata;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SchemaPair;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import oracle.jdbc.OraclePreparedStatement;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;

import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class OracleDatabaseDialect extends GenericDatabaseDialect {
    public OracleDatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "\"", "\""));
    }

    @Override
    protected String currentTimestampDatabaseQuery() {
        return "select CURRENT_TIMESTAMP from dual";
    }

    @Override
    protected String checkConnectionQuery() {
        return "SELECT 1 FROM DUAL";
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
            statement.setObject(index, null);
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
        } else {
            switch (schema.type()) {
                case STRING:
                    return this.maybeBindStringPrimitive(
                        statement, index, schema, value, colDef, fieldName);
                case BYTES:
                    if (colDef.type() == 2004) {
                        if (value instanceof ByteBuffer) {
                            statement.setBlob(
                                index, new ByteArrayInputStream(((ByteBuffer) value).array()));
                        } else {
                            if (!(value instanceof byte[])) {
                                return super.maybeBindPrimitive(
                                    statement, index, schema, value, fieldName);
                            }

                            statement.setBlob(index, new ByteArrayInputStream((byte[]) value));
                        }

                        return true;
                    }
                    break;
                case FLOAT32:
                    ((OraclePreparedStatement) statement).setBinaryFloat(index, (Float) value);
                    return true;
                case FLOAT64:
                    ((OraclePreparedStatement) statement).setBinaryDouble(index, (Double) value);
                    return true;
            }
            return super.maybeBindPrimitive(statement, index, schema, value, fieldName);
        }
    }

    private boolean maybeBindStringPrimitive(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef,
        String fieldName)
        throws SQLException {
        switch (colDef.type()) {
            case -15:
            case -9:
                statement.setNString(index, (String) value);
                return true;
            case 2005:
                int upsertValueLimit = 4000;
                boolean valueBinded = false;
                long valueLength = ((String) value).length();
                if (this.config instanceof JdbcSinkConfig) {
                    String insertMode = this.config.getString("insert.mode");
                    if (insertMode != null
                        && !insertMode.isEmpty()
                        && JdbcSinkConfig.InsertMode.valueOf(insertMode.toUpperCase())
                            == JdbcSinkConfig.InsertMode.UPSERT) {
                        if (valueLength < 4000L) {
                            statement.setCharacterStream(
                                index, new StringReader((String) value), valueLength);
                        } else {
                            statement.setCharacterStream(index, new StringReader((String) value));
                        }

                        valueBinded = true;
                    }
                }

                if (!valueBinded) {
                    statement.setCharacterStream(
                        index, new StringReader((String) value), valueLength);
                }

                return true;
            case 2011:
                statement.setNCharacterStream(index, new StringReader((String) value));
                return true;
            default:
                return super.maybeBindPrimitive(statement, index, schema, value, fieldName);
        }
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            switch (field.schemaName()) {
                case "org.apache.kafka.connect.data.Decimal":
                    return "NUMBER(*," + decimalScaleOf(field) + ")";
                case "org.apache.kafka.connect.data.Date":
                    return "DATE";
                case "org.apache.kafka.connect.data.Time":
                    return "DATE";
                case "org.apache.kafka.connect.data.Timestamp":
                    return "TIMESTAMP";
            }
        }

        switch (field.schemaType()) {
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.MICROSECONDS) {
                        return "TIMESTAMP(6)";
                    }

                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.NANOSECONDS) {
                        return "TIMESTAMP(9)";
                    }
                }

                return "VARCHAR2(4000)";
            case BYTES:
                return "BLOB";
            case FLOAT32:
                return "BINARY_FLOAT";
            case FLOAT64:
                return "BINARY_DOUBLE";
            case INT8:
                return "NUMBER(3,0)";
            case INT16:
                return "NUMBER(5,0)";
            case INT32:
                return "NUMBER(10,0)";
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.MICROSECONDS) {
                        return "TIMESTAMP(6)";
                    }

                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.NANOSECONDS) {
                        return "TIMESTAMP(9)";
                    }
                }

                return "NUMBER(19,0)";
            case BOOLEAN:
                return "NUMBER(1,0)";
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public String buildDropTableStatement(TableId table, DropOptions options) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("DROP TABLE ");
        builder.append(table);
        if (options.cascade()) {
            builder.append(" CASCADE CONSTRAINTS");
        }

        String dropStatement = builder.toString();
        if (!options.ifExists()) {
            return dropStatement;
        } else {
            builder = this.expressionBuilder();
            builder.append("BEGIN ");
            builder.append("EXECUTE IMMEDIATE '" + dropStatement + "' ");
            builder.append("EXCEPTION ");
            builder.append("WHEN OTHERS THEN ");
            builder.append("IF SQLCODE != -942 THEN ");
            builder.append("    RAISE;");
            builder.append("END IF;");
            builder.append("END;");
            return builder.toString();
        }
    }

    @Override
    public List<String> buildAlterTable(TableId table, Collection<SinkRecordField> fields) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("ALTER TABLE ");
        builder.append(table);
        builder.append(" ADD(");
        this.writeColumnsSpec(builder, fields);
        builder.append(")");
        return Collections.singletonList(builder.toString());
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder.Transform<ColumnId> transform =
            (builderx, col) ->
                builderx.append(table)
                    .append(".")
                    .appendColumnName(col.name())
                    .append("=incoming.")
                    .appendColumnName(col.name());
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("merge into ");
        builder.append(table);
        builder.append(" using (select ");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(ExpressionBuilder.columnNamesWithPrefix("? "))
            .of(keyColumns, nonKeyColumns);
        builder.append(" FROM dual) incoming on(");
        builder.appendList().delimitedBy(" and ").transformedBy(transform).of(keyColumns);
        builder.append(")");
        if (nonKeyColumns != null && !nonKeyColumns.isEmpty()) {
            builder.append(" when matched then update set ");
            builder.appendList().delimitedBy(",").transformedBy(transform).of(nonKeyColumns);
        }

        builder.append(" when not matched then insert(");
        builder.appendList().delimitedBy(",").of(nonKeyColumns, keyColumns);
        builder.append(") values(");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNamesWithPrefix("incoming."))
            .of(nonKeyColumns, keyColumns);
        builder.append(")");
        return builder.toString();
    }

    @Override
    protected String sanitizedUrl(String url) {
        return super.sanitizedUrl(url)
            .replaceAll("(:thin:[^/]*)/([^@]*)@", "$1/****@")
            .replaceAll("(:oci[^:]*:[^/]*)/([^@]*)@", "$1/****@");
    }

    @Override
    public TableId parseTableIdentifier(String fqn) {
        TableId tableId = super.parseTableIdentifier(fqn);
        if (this.quoteSqlIdentifiers == QuoteMethod.NEVER) {
            tableId =
                new TableId(
                    tableId.catalogName(),
                    tableId.schemaName(),
                    tableId.tableName().toUpperCase());
        }

        return tableId;
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        try (PreparedStatement stmt =
            connection.prepareStatement(
                "SELECT TABLE_OWNER, TABLE_NAME FROM ALL_SYNONYMS WHERE OWNER = ? AND"
                    + " SYNONYM_NAME = ?")) {
            String tableName = this.parseTableIdentifier(synonymName).tableName();
            stmt.setString(1, connection.getMetaData().getUserName().toUpperCase());
            stmt.setString(2, tableName.toUpperCase());
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getString("TABLE_NAME");
            }
        }

        return null;
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(OracleDatabaseDialect.class.getSimpleName(), "oracle");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new OracleDatabaseDialect(config);
        }
    }
}
