package io.automq.connect.storage.partitioner;

import org.apache.kafka.connect.connector.ConnectRecord;

import java.util.Map;

public interface TimestampExtractor {
    public void configure(Map<String, Object> var1);

    public Long extract(ConnectRecord<?> var1);

    public default Long extract(ConnectRecord<?> record, long nowInMillis) {
        return this.extract(record);
    }
}
