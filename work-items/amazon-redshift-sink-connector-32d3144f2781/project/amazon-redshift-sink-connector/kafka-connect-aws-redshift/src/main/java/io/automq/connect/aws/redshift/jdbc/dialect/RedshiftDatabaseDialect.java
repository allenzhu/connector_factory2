package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.RedshiftSinkConnector;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.TableId;
import io.automq.connect.utils.Version;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class RedshiftDatabaseDialect extends PostgreSqlDatabaseDialect {
    private static final Logger log = LoggerFactory.getLogger(GenericDatabaseDialect.class);

    public RedshiftDatabaseDialect(AbstractConfig config) {
        super(config);
    }

    @Override
    public PreparedStatement createPreparedStatement(Connection db, String query)
        throws SQLException {
        String queryWithPartnerTag =
            "/* -partner Confluent Redshift Connector -version "
                + Version.forClass(RedshiftSinkConnector.class)
                + " */ "
                + query;
        return super.createPreparedStatement(db, queryWithPartnerTag);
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
    public boolean tableExists(Connection connection, TableId tableId) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String[] tableTypes = this.tableTypes(metadata, this.tableTypes);
        String tableTypeDisplay = this.displayableTableTypes(tableTypes, "/");
        log.info(
            "Checking {} dialect for existence of {} {}",
            new Object[]{this, tableTypeDisplay, tableId});
        String quotedName = this.expressionBuilder().append(tableId).toString();
        String queryStr = "SELECT 1 FROM " + quotedName + " WHERE 1=0";

        boolean exists;
        try (Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery(queryStr);) {
            exists = true;
        } catch (SQLException ignored) {
            exists = false;
        } finally {
            connection.commit();
        }

        log.info(
            "Using {} dialect {} {} {}",
            new Object[]{this, tableTypeDisplay, tableId, exists ? "present" : "absent"});
        return exists;
    }

    @Override
    protected String getSqlType(SinkRecordField field) {
        switch (field.schemaType()) {
            case STRING:
                return "VARCHAR(MAX)";
            case BYTES:
                throw new ConnectException(
                    String.format(
                        "%s (%s) type doesn't have a mapping to the SQL database column"
                            + " type",
                        field.schemaName(), field.schemaType()));
            default:
                return super.getSqlType(field);
        }
    }

    @Override
    public TableId parseTableIdentifier(String fqn) {
        return super.parseTableIdentifier(fqn.toLowerCase());
    }

    @Override
    protected ExpressionBuilder.StringLiteralEscaping stringLiteralEscaping() {
        return ExpressionBuilder.StringLiteralEscaping.BACKSLASH;
    }

    public static class Provider extends DatabaseDialectProvider.SubprotocolBasedProvider {
        public Provider() {
            super(RedshiftDatabaseDialect.class.getSimpleName(), "redshift");
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new RedshiftDatabaseDialect(config);
        }
    }
}
