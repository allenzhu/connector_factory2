package io.automq.connect.formatter.api;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;

public interface Formatter {
    public default byte[] formatKey(SinkRecord record) throws ConnectException {
        try {
            return this.formatKey(record.topic(), record.keySchema(), record.key());
        } catch (ConnectException e) {
            throw new ConnectException(
                    String.format(
                            "Unable to serialize record from the %s Kafka Topic (Partition: %d,"
                                    + " Offset: %d)",
                            record.topic(), record.kafkaPartition(), record.kafkaOffset()),
                    (Throwable) e);
        }
    }

    public default byte[] formatKey(String topic, SchemaAndValue schemaAndValue)
            throws ConnectException {
        return this.formatKey(topic, schemaAndValue.schema(), schemaAndValue.value());
    }

    public default byte[] formatKey(String topic, Schema schema, Object value)
            throws ConnectException {
        return this.formatValue(topic, schema, value);
    }

    public default byte[] formatValue(SinkRecord record) throws ConnectException {
        try {
            return this.formatValue(record.topic(), record.valueSchema(), record.value());
        } catch (ConnectException e) {
            throw new ConnectException(
                    String.format(
                            "Unable to serialize record from the %s Kafka Topic (Partition: %d,"
                                    + " Offset: %d)",
                            record.topic(), record.kafkaPartition(), record.kafkaOffset()),
                    (Throwable) e);
        }
    }

    public default byte[] formatValue(String topic, SchemaAndValue schemaAndValue)
            throws ConnectException {
        return this.formatValue(topic, schemaAndValue.schema(), schemaAndValue.value());
    }

    public byte[] formatValue(String var1, Schema var2, Object var3) throws ConnectException;

    public FormatterConfig config();
}
