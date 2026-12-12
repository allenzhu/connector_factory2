package io.automq.connect.storage.partitioner;

import io.automq.connect.storage.errors.PartitionException;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

public class FieldPartitioner<T> extends DefaultPartitioner<T> {
    private static final Logger log = LoggerFactory.getLogger(FieldPartitioner.class);
    private List<String> fieldNames;

    @Override
    public void configure(Map<String, Object> config) {
        this.fieldNames = (List) config.get("partition.field.name");
        this.delim = (String) config.get("directory.delim");
    }

    @Override
    public String encodePartition(SinkRecord sinkRecord) {
        Object value = sinkRecord.value();
        if (value instanceof Struct) {
            Schema valueSchema = sinkRecord.valueSchema();
            Struct struct = (Struct) value;
            StringBuilder builder = new StringBuilder();
            for (String fieldName : this.fieldNames) {
                Object partitionKey;
                if (builder.length() > 0) {
                    builder.append(this.delim);
                }
                if ((partitionKey = struct.get(fieldName)) == null) {
                    builder.append(fieldName + "=null");
                    continue;
                }
                String encodedValue =
                        this.encodePartitionValue(fieldName, partitionKey, valueSchema);
                builder.append(encodedValue);
            }
            return builder.toString();
        }
        log.error("Value is not Struct type.");
        throw new PartitionException("Error encoding partition.");
    }

    private String encodePartitionValue(String fieldName, Object partitionKey, Schema valueSchema) {
        Schema.Type type = valueSchema.field(fieldName).schema().type();
        switch (type) {
            case INT8:
            case INT16:
            case INT32:
            case INT64:
            {
                Number record = (Number) partitionKey;
                return fieldName + "=" + record.toString();
            }
            case STRING:
            {
                return fieldName + "=" + (String) partitionKey;
            }
            case BOOLEAN:
            {
                boolean booleanRecord = (Boolean) partitionKey;
                return fieldName + "=" + Boolean.toString(booleanRecord);
            }
        }
        log.error("Type {} is not supported as a partition key.", (Object) type.getName());
        throw new PartitionException("Error encoding partition.");
    }

    @Override
    public List<T> partitionFields() {
        if (this.partitionFields == null) {
            this.partitionFields =
                    this.newSchemaGenerator(this.config)
                            .newPartitionFields(String.join(",", this.fieldNames));
        }
        return this.partitionFields;
    }
}
