package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

public class TimestampTableQuerier extends TimestampIncrementingTableQuerier {
    private static final Logger log = LoggerFactory.getLogger(TimestampTableQuerier.class);
    private boolean exhaustedResultSet;
    private TimestampTableQuerier.PendingRecord nextRecord;
    private Timestamp latestCommittableTimestamp = this.offset.getTimestampOffset();

    public TimestampTableQuerier(
        DatabaseDialect dialect,
        TableQuerier.QueryMode mode,
        String name,
        String topicPrefix,
        List<String> timestampColumnNames,
        Map<String, Object> offsetMap,
        Long timestampDelay,
        ZoneId zoneId,
        String suffix,
        JdbcSourceConnectorConfig.TimestampGranularity timestampGranularity) {
        super(
            dialect,
            mode,
            name,
            topicPrefix,
            timestampColumnNames,
            null,
            offsetMap,
            timestampDelay,
            zoneId,
            suffix,
            timestampGranularity);
        this.exhaustedResultSet = false;
        this.nextRecord = null;
    }

    @Override
    public boolean next() throws SQLException {
        if (this.exhaustedResultSet && this.nextRecord == null) {
            return false;
        } else {
            if (this.nextRecord == null) {
                if (!this.resultSet.next()) {
                    this.exhaustedResultSet = true;
                    return false;
                }

                this.nextRecord = this.doExtractRecord();
            }

            if (!this.resultSet.next()) {
                this.exhaustedResultSet = true;
            }

            return true;
        }
    }

    @Override
    protected ResultSet executeQuery() throws SQLException {
        ResultSet result = super.executeQuery();
        this.exhaustedResultSet = false;
        return result;
    }

    @Override
    public SourceRecord extractRecord() {
        if (this.nextRecord == null) {
            log.error("No more records are available");
            throw new IllegalStateException("No more records are available");
        } else {
            TimestampTableQuerier.PendingRecord currentRecord = this.nextRecord;
            this.nextRecord = this.exhaustedResultSet ? null : this.doExtractRecord();
            if (this.nextRecord == null
                || this.canCommitTimestamp(
                    currentRecord.timestamp(), this.nextRecord.timestamp())) {
                this.latestCommittableTimestamp = currentRecord.timestamp();
                this.offset =
                    new TimestampIncrementingOffset(this.latestCommittableTimestamp, null);
            }

            return currentRecord.record(this.offset);
        }
    }

    private TimestampTableQuerier.PendingRecord doExtractRecord() {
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

        TimestampIncrementingOffset timestampOffset =
            this.criteria.extractValues(
                this.schemaMapping.schema(),
                record,
                this.offset,
                this.timestampGranularity);
        Timestamp timestamp =
            timestampOffset.hasTimestampOffset() ? timestampOffset.getTimestampOffset() : null;
        return new TimestampTableQuerier.PendingRecord(
            this.partition, timestamp, this.topic, record.schema(), record);
    }

    private boolean canCommitTimestamp(Timestamp current, Timestamp next) {
        return current == null || next == null || current.before(next);
    }

    @Override
    public void reset(long now, boolean resetOffset) {
        this.nextRecord = null;
        super.reset(now, resetOffset);
    }

    @Override
    public String toString() {
        return "TimestampTableQuerier{table="
            + this.tableId
            + ", query='"
            + this.query
            + '\''
            + ", topicPrefix='"
            + this.topicPrefix
            + '\''
            + ", timestampColumns="
            + this.timestampColumnNames
            + '}';
    }

    private static class PendingRecord {
        private final Map<String, String> partition;
        private final Timestamp timestamp;
        private final String topic;
        private final Schema valueSchema;
        private final Object value;

        public PendingRecord(
            Map<String, String> partition,
            Timestamp timestamp,
            String topic,
            Schema valueSchema,
            Object value) {
            this.partition = partition;
            this.timestamp = timestamp;
            this.topic = topic;
            this.valueSchema = valueSchema;
            this.value = value;
        }

        public Timestamp timestamp() {
            return this.timestamp;
        }

        public SourceRecord record(TimestampIncrementingOffset offset) {
            return new SourceRecord(
                this.partition, offset.toMap(), this.topic, this.valueSchema, this.value);
        }
    }
}
