package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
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

public class VerticaDatabaseDialect extends GenericDatabaseDialect {
    public VerticaDatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "\"", "\""));
    }

    @Override
    protected ExpressionBuilder.StringLiteralEscaping stringLiteralEscaping() {
        return ExpressionBuilder.StringLiteralEscaping.ESCAPE_STRING_SYNTAX;
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            switch (field.schemaName()) {
                case "org.apache.kafka.connect.data.Decimal":
                    return "DECIMAL(18," + decimalScaleOf(field) + ")";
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
                return "INT";
            case INT16:
                return "INT";
            case INT32:
                return "INT";
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "TIMESTAMP";
                }

                return "INT";
            case FLOAT32:
                return "FLOAT";
            case FLOAT64:
                return "FLOAT";
            case BOOLEAN:
                return "BOOLEAN";
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "TIMESTAMP";
                }

                return "VARCHAR(1024)";
            case BYTES:
                return "VARBINARY(1024)";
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
    public String resolveSynonym(Connection connection, String tableId) throws SQLException {
        throw new SQLException("Vertica does not support synonyms. Please use views instead.");
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(VerticaDatabaseDialect.class.getSimpleName(), "vertica");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new VerticaDatabaseDialect(config);
        }
    }
}
