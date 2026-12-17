package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Map;

public class BulkTableQuerier extends TableQuerier {
    private static final Logger log = LoggerFactory.getLogger(BulkTableQuerier.class);

    public BulkTableQuerier(
        DatabaseDialect dialect,
        TableQuerier.QueryMode mode,
        String name,
        String topicPrefix,
        String suffix) {
        super(dialect, mode, name, topicPrefix, suffix);
    }

    @Override
    protected void createPreparedStatement(Connection db) throws SQLException {
        ExpressionBuilder builder = this.dialect.expressionBuilder();
        switch (this.mode) {
            case TABLE:
                builder.append("SELECT * FROM ").append(this.tableId);
                break;
            case QUERY:
                builder.append(this.query);
                break;
            default:
                throw new ConnectException("Unknown mode: " + this.mode);
        }

        this.addSuffixIfPresent(builder);
        String queryStr = builder.toString();
        this.recordQuery(queryStr);
        log.trace("{} prepared SQL query: {}", this, queryStr);
        this.stmt = this.dialect.createPreparedStatement(db, queryStr);
    }

    @Override
    protected ResultSet executeQuery() throws SQLException {
        return this.stmt.executeQuery();
    }

    @Override
    public SourceRecord extractRecord() throws SQLException {
        Struct record = new Struct(this.schemaMapping.schema());

        for (SchemaMapping.FieldSetter setter : this.schemaMapping.fieldSetters()) {
            try {
                setter.setField(record, this.resultSet);
            } catch (IOException failure) {
                log.warn("Error mapping fields into Connect record", failure);
                throw new ConnectException(failure);
            } catch (SQLException failure) {
                SQLException redacted = LogUtil.redactSensitiveData(failure);
                log.warn("SQL error mapping fields into Connect record", redacted);
                throw new DataException(redacted);
            }
        }

        String topic;
        Map<String, String> partition;
        switch (this.mode) {
            case TABLE:
                String name = this.tableId.tableName();
                partition = Collections.singletonMap("table", name);
                topic = this.topicPrefix + name;
                break;
            case QUERY:
                partition = Collections.singletonMap("query", "query");
                topic = this.topicPrefix;
                break;
            default:
                throw new ConnectException("Unexpected query mode: " + this.mode);
        }

        return new SourceRecord(partition, null, topic, record.schema(), record);
    }

    @Override
    public String toString() {
        return "BulkTableQuerier{table='"
            + this.tableId
            + '\''
            + ", query='"
            + this.query
            + '\''
            + ", topicPrefix='"
            + this.topicPrefix
            + '\''
            + '}';
    }
}
