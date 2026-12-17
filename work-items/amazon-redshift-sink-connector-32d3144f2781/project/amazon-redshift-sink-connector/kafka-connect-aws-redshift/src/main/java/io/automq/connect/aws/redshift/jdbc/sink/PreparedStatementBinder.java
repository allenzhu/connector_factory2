package io.automq.connect.aws.redshift.jdbc.sink;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.FieldsMetadata;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SchemaPair;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Objects;

public class PreparedStatementBinder implements DatabaseDialect.StatementBinder {
    private final JdbcSinkConfig.PrimaryKeyMode pkMode;
    private final PreparedStatement statement;
    private final SchemaPair schemaPair;
    private final FieldsMetadata fieldsMetadata;
    private final JdbcSinkConfig.InsertMode insertMode;
    private final DatabaseDialect dialect;
    private final TableDefinition tabDef;
    private final boolean replaceNullWithDefault;

    @Deprecated
    public PreparedStatementBinder(
        DatabaseDialect dialect,
        PreparedStatement statement,
        JdbcSinkConfig.PrimaryKeyMode pkMode,
        SchemaPair schemaPair,
        FieldsMetadata fieldsMetadata,
        JdbcSinkConfig.InsertMode insertMode,
        boolean replaceNullWithDefault) {
        this(
            dialect,
            statement,
            pkMode,
            schemaPair,
            fieldsMetadata,
            null,
            insertMode,
            replaceNullWithDefault);
    }

    public PreparedStatementBinder(
        DatabaseDialect dialect,
        PreparedStatement statement,
        JdbcSinkConfig.PrimaryKeyMode pkMode,
        SchemaPair schemaPair,
        FieldsMetadata fieldsMetadata,
        TableDefinition tabDef,
        JdbcSinkConfig.InsertMode insertMode,
        boolean replaceNullWithDefault) {
        this.dialect = dialect;
        this.pkMode = pkMode;
        this.statement = statement;
        this.schemaPair = schemaPair;
        this.fieldsMetadata = fieldsMetadata;
        this.insertMode = insertMode;
        this.tabDef = tabDef;
        this.replaceNullWithDefault = replaceNullWithDefault;
    }

    @Override
    public void bindRecord(SinkRecord record) throws SQLException {
        Struct valueStruct = (Struct) record.value();
        boolean isDelete = Objects.isNull(valueStruct);
        int index = 1;
        if (isDelete) {
            this.bindKeyFields(record, index);
        } else {
            switch (this.insertMode) {
                case INSERT:
                case UPSERT:
                    index = this.bindKeyFields(record, index);
                    this.bindNonKeyFields(record, valueStruct, index);
                    break;
                case UPDATE:
                    index = this.bindNonKeyFields(record, valueStruct, index);
                    this.bindKeyFields(record, index);
                    break;
                default:
                    throw new AssertionError();
            }
        }

        this.statement.addBatch();
    }

    protected int bindKeyFields(SinkRecord record, int index) throws SQLException {
        switch (this.pkMode) {
            case NONE:
                if (!this.fieldsMetadata.keyFieldNames.isEmpty()) {
                    throw new AssertionError();
                }
                break;
            case KAFKA:
                assert this.fieldsMetadata.keyFieldNames.size() == 3;

                this.bindField(
                    index++,
                    Schema.STRING_SCHEMA,
                    record.topic(),
                    JdbcSinkConfig.DEFAULT_KAFKA_PK_NAMES.get(0));
                this.bindField(
                    index++,
                    Schema.INT32_SCHEMA,
                    record.kafkaPartition(),
                    JdbcSinkConfig.DEFAULT_KAFKA_PK_NAMES.get(1));
                this.bindField(
                    index++,
                    Schema.INT64_SCHEMA,
                    record.kafkaOffset(),
                    JdbcSinkConfig.DEFAULT_KAFKA_PK_NAMES.get(2));
                break;
            case RECORD_KEY:
                if (this.schemaPair.keySchema.type().isPrimitive()) {
                    assert this.fieldsMetadata.keyFieldNames.size() == 1;

                    this.bindField(
                        index++,
                        this.schemaPair.keySchema,
                        record.key(),
                        this.fieldsMetadata.keyFieldNames.iterator().next());
                } else {
                    for (String fieldName : this.fieldsMetadata.keyFieldNames) {
                        Field field = this.schemaPair.keySchema.field(fieldName);
                        this.bindField(
                            index++,
                            field.schema(),
                            ((Struct) record.key()).get(field),
                            fieldName);
                    }
                }
                break;
            case RECORD_VALUE:
                for (String fieldName : this.fieldsMetadata.keyFieldNames) {
                    Field field = this.schemaPair.valueSchema.field(fieldName);
                    this.bindField(
                        index++,
                        field.schema(),
                        ((Struct) record.value()).get(field),
                        fieldName);
                }
                break;
            default:
                throw new ConnectException("Unknown primary key mode: " + this.pkMode);
        }

        return index;
    }

    protected int bindNonKeyFields(SinkRecord record, Struct valueStruct, int index)
        throws SQLException {
        for (String fieldName : this.fieldsMetadata.nonKeyFieldNames) {
            Field field = record.valueSchema().field(fieldName);
            Object objectValue =
                this.replaceNullWithDefault
                    ? valueStruct.get(field)
                    : valueStruct.getWithoutDefault(field.name());
            this.bindField(index++, field.schema(), objectValue, fieldName);
        }

        return index;
    }

    @Deprecated
    protected void bindField(int index, Schema schema, Object value) throws SQLException {
        this.dialect.bindField(this.statement, index, schema, value);
    }

    protected void bindField(int index, Schema schema, Object value, String fieldName)
        throws SQLException {
        ColumnDefinition colDef =
            this.tabDef == null ? null : this.tabDef.definitionForColumn(fieldName);
        this.dialect.bindField(this.statement, index, schema, value, colDef, fieldName);
    }
}
