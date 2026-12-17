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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class SqliteDatabaseDialect extends GenericDatabaseDialect {
    public SqliteDatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "`", "`"));
    }

    @Override
    protected boolean includeTable(TableId table) {
        return !table.tableName().startsWith("sqlite_");
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            switch (field.schemaName()) {
                case "org.apache.kafka.connect.data.Decimal":
                case "org.apache.kafka.connect.data.Date":
                case "org.apache.kafka.connect.data.Time":
                case "org.apache.kafka.connect.data.Timestamp":
                    return "NUMERIC";
            }
        }

        switch (field.schemaType()) {
            case BOOLEAN:
            case INT8:
            case INT16:
            case INT32:
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "NUMERIC";
                }

                return "INTEGER";
            case FLOAT32:
            case FLOAT64:
                return "REAL";
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "NUMERIC";
                }

                return "TEXT";
            case BYTES:
                return "BLOB";
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public List<String> buildAlterTable(TableId table, Collection<SinkRecordField> fields) {
        List<String> queries = new ArrayList<>(fields.size());

        for (SinkRecordField field : fields) {
            queries.addAll(super.buildAlterTable(table, Collections.singleton(field)));
        }

        return queries;
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("INSERT OR REPLACE INTO ");
        builder.append(table);
        builder.append("(");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns, nonKeyColumns);
        builder.append(") VALUES(");
        builder.appendMultiple(",", "?", keyColumns.size() + nonKeyColumns.size());
        builder.append(")");
        return builder.toString();
    }

    @Override
    protected String currentTimestampDatabaseQuery() {
        return "SELECT strftime('%Y-%m-%d %H:%M:%S.%f','now')";
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        throw new SQLException("SQLite does not support synonyms. Please use views instead.");
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(SqliteDatabaseDialect.class.getSimpleName(), "sqlite");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new SqliteDatabaseDialect(config);
        }
    }
}
