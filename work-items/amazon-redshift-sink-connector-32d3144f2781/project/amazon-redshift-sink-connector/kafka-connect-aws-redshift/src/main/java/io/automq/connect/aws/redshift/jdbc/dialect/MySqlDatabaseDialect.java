package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.common.config.AbstractConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collection;
import java.util.Collections;

public class MySqlDatabaseDialect extends GenericDatabaseDialect {
    private final Logger log = LoggerFactory.getLogger(MySqlDatabaseDialect.class);
    static final String SQL_MODE_QUERY = "SELECT @@SESSION.sql_mode";
    private static final String NO_BACKSLASH_ESCAPES = "NO_BACKSLASH_ESCAPES";
    private volatile boolean backslashEscapesActive = true;

    public MySqlDatabaseDialect(AbstractConfig config) {
        super(config, new IdentifierRules(".", "`", "`"));
    }

    @Override
    protected void initializePreparedStatement(PreparedStatement stmt) throws SQLException {
        super.initializePreparedStatement(stmt);
        this.log.trace(
            "Initializing PreparedStatement fetch direction to FETCH_FORWARD for '{}'", stmt);
        stmt.setFetchDirection(1000);
    }

    @Override
    public Connection getConnection() throws SQLException {
        Connection connection = super.getConnection();
        this.detectBackslashEscapes(connection);
        return connection;
    }

    void detectBackslashEscapes(Connection connection) {
        boolean active = true;

        try (Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT @@SESSION.sql_mode");) {
            active = !rs.next() || !containsNoBackslashEscapes(rs.getString(1));
        } catch (SQLException failure) {
            this.log.warn(
                "Unable to read sql_mode; assuming backslash escapes are active", failure);
        }

        this.backslashEscapesActive = active;
        this.log.debug("MySQL backslash escapes active: {}", active);
    }

    private static boolean containsNoBackslashEscapes(String sqlMode) {
        if (sqlMode == null) {
            return false;
        } else {
            for (String mode : sqlMode.split(",")) {
                if ("NO_BACKSLASH_ESCAPES".equalsIgnoreCase(mode.trim())) {
                    return true;
                }
            }

            return false;
        }
    }

    protected boolean backslashEscapesActive() {
        return this.backslashEscapesActive;
    }

    @Override
    protected ExpressionBuilder.StringLiteralEscaping stringLiteralEscaping() {
        return this.backslashEscapesActive()
            ? ExpressionBuilder.StringLiteralEscaping.BACKSLASH
            : ExpressionBuilder.StringLiteralEscaping.STANDARD;
    }

    @Override
    protected Collection<String> extraForbiddenUnquotedIdentifierSequences() {
        return Collections.singletonList("#");
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        if (field.schemaName() != null) {
            switch (field.schemaName()) {
                case "org.apache.kafka.connect.data.Decimal":
                    return "DECIMAL(65," + decimalScaleOf(field) + ")";
                case "org.apache.kafka.connect.data.Date":
                    return "DATE";
                case "org.apache.kafka.connect.data.Time":
                    return "TIME(3)";
                case "org.apache.kafka.connect.data.Timestamp":
                    return "DATETIME(3)";
            }
        }

        switch (field.schemaType()) {
            case INT8:
                return "TINYINT";
            case INT16:
                return "SMALLINT";
            case INT32:
                return "INT";
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "DATETIME(6)";
                }

                return "BIGINT";
            case FLOAT32:
                return "FLOAT";
            case FLOAT64:
                return "DOUBLE";
            case BOOLEAN:
                return "TINYINT";
            case STRING:
                if (this.config instanceof JdbcSinkConfig
                    && this.config.getList("timestamp.fields.list").contains(field.name())) {
                    return "DATETIME(6)";
                }

                return "TEXT";
            case BYTES:
                return "VARBINARY(1024)";
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder.Transform<ColumnId> transform =
            (builderx, col) -> {
                builderx.appendColumnName(col.name());
                builderx.append("=values(");
                builderx.appendColumnName(col.name());
                builderx.append(")");
                };
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("insert into ");
        builder.append(table);
        builder.append("(");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns, nonKeyColumns);
        builder.append(") values(");
        builder.appendMultiple(",", "?", keyColumns.size() + nonKeyColumns.size());
        builder.append(") on duplicate key update ");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(transform)
            .of(nonKeyColumns.isEmpty() ? keyColumns : nonKeyColumns);
        return builder.toString();
    }

    @Override
    protected String sanitizedUrl(String url) {
        return super.sanitizedUrl(url)
            .replaceAll("(?i)([(,]password=)[^,)]*", "$1****")
            .replaceAll("(://[^:]*:)([^@]*)@", "$1****@");
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        throw new SQLException("MySQL does not support synonyms. Please use views instead.");
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(MySqlDatabaseDialect.class.getSimpleName(), "mariadb", "mysql");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new MySqlDatabaseDialect(config);
        }
    }
}
