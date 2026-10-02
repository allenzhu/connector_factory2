package io.automq.connect.s3.util;

import io.automq.connect.storage.partitioner.Partitioner;

import org.apache.kafka.connect.sink.SinkRecord;

import java.util.List;
import java.util.Map;

public class TombstoneSupportedPartitioner<T> extends DelegatingPartitioner<T> {

    private final String tombstonePartition;

    public TombstoneSupportedPartitioner(
            Partitioner<T> delegatePartitioner, String tombstonePartition) {
        super(delegatePartitioner);
        this.tombstonePartition = tombstonePartition;
    }

    @Override
    public void configure(Map<String, Object> map) {
        delegatePartitioner.configure(map);
    }

    @Override
    public String encodePartition(SinkRecord sinkRecord) {
        return sinkRecord.value() == null
                ? this.tombstonePartition
                : delegatePartitioner.encodePartition(sinkRecord);
    }

    @Override
    public String generatePartitionedPath(String s, String s1) {
        return delegatePartitioner.generatePartitionedPath(s, s1);
    }

    @Override
    public List<T> partitionFields() {
        return delegatePartitioner.partitionFields();
    }
}
