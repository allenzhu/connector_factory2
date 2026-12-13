package io.automq.connect.s3.shaded.util;

import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import io.automq.connect.storage.partitioner.Partitioner;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;

public class SchemaPartitioner<T> implements Partitioner<T> {
    private final Partitioner<T> delegatePartitioner;
    private S3SinkConnectorConfig.AffixType schemaAffixType;
    private String delim;

    public SchemaPartitioner(Partitioner<T> delegatePartitioner) {
        this.delegatePartitioner = delegatePartitioner;
    }

    @Override
    public void configure(Map<String, Object> config) {
        this.delim = (String) config.get("directory.delim");
        this.schemaAffixType =
                S3SinkConnectorConfig.AffixType.valueOf(
                        (String) config.get("s3.schema.partition.affix.type"));
        this.delegatePartitioner.configure(config);
    }

    @Override
    public String encodePartition(SinkRecord sinkRecord) {
        String encodePartition = this.delegatePartitioner.encodePartition(sinkRecord);
        Schema valueSchema = sinkRecord.valueSchema();
        String valueSchemaName = valueSchema != null ? valueSchema.name() : null;
        return this.generateSchemaBasedPath(encodePartition, valueSchemaName);
    }

    @Override
    public String encodePartition(SinkRecord sinkRecord, long nowInMillis) {
        String encodePartition = this.delegatePartitioner.encodePartition(sinkRecord, nowInMillis);
        Schema valueSchema = sinkRecord.valueSchema();
        String valueSchemaName = valueSchema != null ? valueSchema.name() : null;
        return this.generateSchemaBasedPath(encodePartition, valueSchemaName);
    }

    private String generateSchemaBasedPath(String encodedPartition, String schemaName) {
        if (this.schemaAffixType == S3SinkConnectorConfig.AffixType.PREFIX) {
            return "schema_name=" + schemaName + this.delim + encodedPartition;
        }
        return encodedPartition + this.delim + "schema_name=" + schemaName;
    }

    @Override
    public String generatePartitionedPath(String topic, String encodedPartition) {
        return this.delegatePartitioner.generatePartitionedPath(topic, encodedPartition);
    }

    @Override
    public List<T> partitionFields() {
        return this.delegatePartitioner.partitionFields();
    }
}
