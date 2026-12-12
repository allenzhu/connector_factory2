package io.automq.connect.storage.partitioner;

import org.apache.kafka.connect.sink.SinkRecord;

import java.util.List;
import java.util.Map;

public interface Partitioner<T> {
    public void configure(Map<String, Object> var1);

    public String encodePartition(SinkRecord var1);

    public default String encodePartition(SinkRecord sinkRecord, long nowInMillis) {
        return this.encodePartition(sinkRecord);
    }

    public String generatePartitionedPath(String var1, String var2);

    public List<T> partitionFields();
}
