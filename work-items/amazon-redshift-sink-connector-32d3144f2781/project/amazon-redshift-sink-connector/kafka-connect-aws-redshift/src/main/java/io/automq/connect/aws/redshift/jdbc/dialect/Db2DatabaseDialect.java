package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.common.config.AbstractConfig;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;

public class Db2DatabaseDialect extends GenericDatabaseDialect {
    public Db2DatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "\"", "\""));
    }

    @Override
    protected String currentTimestampDatabaseQuery() {
        return "SELECT CURRENT_TIMESTAMP(12) FROM SYSIBM.SYSDUMMY1";
    }

    @Override
    protected String checkConnectionQuery() {
        return "SELECT 1 FROM SYSIBM.SYSDUMMY1";
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            switch (field.schemaName()) {
                case "org.apache.kafka.connect.data.Decimal":
                    return "DECIMAL(31," + decimalScaleOf(field) + ")";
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
                return "SMALLINT";
            case INT16:
                return "SMALLINT";
            case INT32:
                return "INTEGER";
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.MICROSECONDS) {
                        return "TIMESTAMP";
                    }

                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.NANOSECONDS) {
                        return "TIMESTAMP(9)";
                    }
                }

                return "BIGINT";
            case FLOAT32:
                return "FLOAT";
            case FLOAT64:
                return "DOUBLE";
            case BOOLEAN:
                return "SMALLINT";
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.MICROSECONDS) {
                        return "TIMESTAMP";
                    }

                    if (((JdbcSinkConfig) this.config).timestampPrecisionMode
                        == JdbcSinkConfig.TimestampPrecisionMode.NANOSECONDS) {
                        return "TIMESTAMP(9)";
                    }
                }

                return "VARCHAR(32672)";
            case BYTES:
                return "BLOB(64000)";
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder.Transform<ColumnId> transform =
            (builderx, col) ->
                builderx.append(table)
                    .append(".")
                    .appendColumnName(col.name())
                    .append("=DAT.")
                    .appendColumnName(col.name());
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("merge into ");
        builder.append(table);
        builder.append(" using (values(");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(ExpressionBuilder.placeholderInsteadOfColumnNames("?"))
            .of(keyColumns, nonKeyColumns);
        builder.append(")) as DAT(");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns, nonKeyColumns);
        builder.append(") on ");
        builder.appendList().delimitedBy(" and ").transformedBy(transform).of(keyColumns);
        if (nonKeyColumns != null && !nonKeyColumns.isEmpty()) {
            builder.append(" when matched then update set ");
            builder.appendList().delimitedBy(", ").transformedBy(transform).of(nonKeyColumns);
        }

        builder.append(" when not matched then insert(");
        builder.appendList().delimitedBy(",").of(nonKeyColumns, keyColumns);
        builder.append(") values(");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNamesWithPrefix("DAT."))
            .of(nonKeyColumns, keyColumns);
        builder.append(")");
        return builder.toString();
    }

    @Override
    protected String sanitizedUrl(String url) {
        return super.sanitizedUrl(url).replaceAll("(?i)([:;]password=)[^;]*", "$1****");
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        throw new SQLException("DB2 does not support synonyms. Please use views instead.");
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(Db2DatabaseDialect.class.getSimpleName(), "db2", "db2j", "ibmdb");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new Db2DatabaseDialect(config);
        }
    }
}
