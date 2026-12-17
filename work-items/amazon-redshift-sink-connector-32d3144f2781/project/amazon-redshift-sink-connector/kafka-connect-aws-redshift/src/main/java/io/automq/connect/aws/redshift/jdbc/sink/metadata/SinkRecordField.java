package io.automq.connect.aws.redshift.jdbc.sink.metadata;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Schema.Type;

import java.util.Map;

public class SinkRecordField {
    private final Schema schema;
    private final String name;
    private final boolean isPrimaryKey;

    public SinkRecordField(Schema schema, String name, boolean isPrimaryKey) {
        this.schema = schema;
        this.name = name;
        this.isPrimaryKey = isPrimaryKey;
    }

    public Schema schema() {
        return this.schema;
    }

    public String schemaName() {
        return this.schema.name();
    }

    public Map<String, String> schemaParameters() {
        return this.schema.parameters();
    }

    public Type schemaType() {
        return this.schema.type();
    }

    public String name() {
        return this.name;
    }

    public boolean isOptional() {
        return !this.isPrimaryKey && this.schema.isOptional();
    }

    public Object defaultValue() {
        return this.schema.defaultValue();
    }

    public boolean isPrimaryKey() {
        return this.isPrimaryKey;
    }

    @Override
    public String toString() {
        return "SinkRecordField{schema="
            + this.schema
            + ", name='"
            + this.name
            + '\''
            + ", isPrimaryKey="
            + this.isPrimaryKey
            + '}';
    }
}
