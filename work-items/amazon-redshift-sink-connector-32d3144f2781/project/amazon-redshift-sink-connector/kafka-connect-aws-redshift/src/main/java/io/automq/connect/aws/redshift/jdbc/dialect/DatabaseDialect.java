package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.FieldsMetadata;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SchemaPair;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.source.ColumnMapping;
import io.automq.connect.aws.redshift.jdbc.source.JdbcSourceConnectorConfig;
import io.automq.connect.aws.redshift.jdbc.source.TimestampIncrementingCriteria;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.ConnectionProvider;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Calendar;
import java.util.Collection;
import java.util.List;
import java.util.Map;

public interface DatabaseDialect extends ConnectionProvider {
    String name();

    PreparedStatement createPreparedStatement(Connection connection, String sql)
        throws SQLException;

    TableId parseTableIdentifier(String name);

    IdentifierRules identifierRules();

    ExpressionBuilder expressionBuilder();

    Timestamp currentTimeOnDB(Connection connection, Calendar calendar)
        throws SQLException, ConnectException;

    List<TableId> tableIds(Connection connection) throws SQLException;

    boolean tableExists(Connection connection, TableId table) throws SQLException;

    void setConnectionIsolationMode(
        Connection connection,
        JdbcSourceConnectorConfig.TransactionIsolationMode isolationMode);

    Map<ColumnId, ColumnDefinition> describeColumns(
        Connection connection, String tablePattern, String columnPattern) throws SQLException;

    Map<ColumnId, ColumnDefinition> describeColumns(
        Connection connection,
        String catalogPattern,
        String schemaPattern,
        String tablePattern,
        String columnPattern)
        throws SQLException;

    Map<ColumnId, ColumnDefinition> describeColumns(ResultSetMetaData metadata) throws SQLException;

    TableDefinition describeTable(Connection connection, TableId table) throws SQLException;

    Map<ColumnId, ColumnDefinition> describeColumnsByQuerying(Connection connection, TableId table)
        throws SQLException;

    TimestampIncrementingCriteria criteriaFor(ColumnId incrementingColumn, List<ColumnId> columns);

    String addFieldToSchema(ColumnDefinition column, SchemaBuilder builder);

    void applyDdlStatements(Connection connection, List<String> statements) throws SQLException;

    @Deprecated
    String buildInsertStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns);

    default String buildInsertStatement(
        TableId table,
        Collection<ColumnId> keyColumns,
        Collection<ColumnId> nonKeyColumns,
        TableDefinition definition) {
        return this.buildInsertStatement(table, keyColumns, nonKeyColumns);
    }

    @Deprecated
    String buildUpdateStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns);

    default String buildUpdateStatement(
        TableId table,
        Collection<ColumnId> keyColumns,
        Collection<ColumnId> nonKeyColumns,
        TableDefinition definition) {
        return this.buildUpdateStatement(table, keyColumns, nonKeyColumns);
    }

    @Deprecated
    String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns);

    default String buildUpsertQueryStatement(
        TableId table,
        Collection<ColumnId> keyColumns,
        Collection<ColumnId> nonKeyColumns,
        TableDefinition definition) {
        return this.buildUpsertQueryStatement(table, keyColumns, nonKeyColumns);
    }

    default String buildDeleteStatement(TableId table, Collection<ColumnId> keyColumns) {
        throw new UnsupportedOperationException();
    }

    String buildDropTableStatement(TableId table, DropOptions options);

    String buildCreateTableStatement(TableId table, Collection<SinkRecordField> fields);

    List<String> buildAlterTable(TableId table, Collection<SinkRecordField> fields);

    @Deprecated
    DatabaseDialect.StatementBinder statementBinder(
        PreparedStatement statement,
        JdbcSinkConfig.PrimaryKeyMode pkMode,
        SchemaPair pair,
        FieldsMetadata fields,
        JdbcSinkConfig.InsertMode insertMode,
        boolean replaceNullWithDefault);

    default DatabaseDialect.StatementBinder statementBinder(
        PreparedStatement statement,
        JdbcSinkConfig.PrimaryKeyMode pkMode,
        SchemaPair schemaPair,
        FieldsMetadata fieldsMetadata,
        TableDefinition tableDefinition,
        JdbcSinkConfig.InsertMode insertMode,
        boolean replaceNullWithDefault) {
        return this.statementBinder(
            statement, pkMode, schemaPair, fieldsMetadata, insertMode, replaceNullWithDefault);
    }

    void validateSpecificColumnTypes(ResultSetMetaData metadata, List<ColumnId> columns)
        throws ConnectException;

    @Deprecated
    void bindField(PreparedStatement statement, int index, Schema schema, Object value)
        throws SQLException;

    default void bindField(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef)
        throws SQLException {
        this.bindField(statement, index, schema, value);
    }

    default void bindField(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef,
        String fieldName)
        throws SQLException {
        this.bindField(statement, index, schema, value, colDef);
    }

    DatabaseDialect.ColumnConverter createColumnConverter(ColumnMapping mapping);

    String resolveSynonym(Connection connection, String name) throws SQLException;

    @FunctionalInterface
    public interface ColumnConverter {
        Object convert(ResultSet rs) throws SQLException, IOException;
    }

    @FunctionalInterface
    public interface StatementBinder {
        void bindRecord(SinkRecord record) throws SQLException;
    }
}
