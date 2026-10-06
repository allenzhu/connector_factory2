package io.automq.connect.rabbitmq;

import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.transforms.Transformation;

/** SMTs that promote a RabbitMQ header to a record key or value. */
public abstract class ExtractHeader<R extends ConnectRecord<R>> implements Transformation<R> {
    private String headerKey;

    @Override
    public ConfigDef config() {
        return ExtractHeaderConfig.config();
    }

    protected SchemaAndValue extractHeader(R record) {
        if (record.headers() == null) {
            throw new DataException("Headers cannot be null.");
        }
        Header header = record.headers().lastWithName(headerKey);
        if (header == null) {
            throw new DataException(String.format("Could not find header '%s'", headerKey));
        }
        return new SchemaAndValue(header.schema(), header.value());
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(Map<String, ?> settings) {
        ExtractHeaderConfig config = new ExtractHeaderConfig(settings);
        headerKey = "rabbitmq.headers." + config.headerName;
    }

    public static class Value<R extends ConnectRecord<R>> extends ExtractHeader<R> {
        @Override
        public R apply(R record) {
            SchemaAndValue headerValue = extractHeader(record);
            return record.newRecord(record.topic(), record.kafkaPartition(), record.keySchema(), record.key(),
                headerValue.schema(), headerValue.value(), record.timestamp());
        }
    }

    public static class Key<R extends ConnectRecord<R>> extends ExtractHeader<R> {
        @Override
        public R apply(R record) {
            SchemaAndValue headerValue = extractHeader(record);
            return record.newRecord(record.topic(), record.kafkaPartition(), headerValue.schema(), headerValue.value(),
                record.valueSchema(), record.value(), record.timestamp());
        }
    }
}
