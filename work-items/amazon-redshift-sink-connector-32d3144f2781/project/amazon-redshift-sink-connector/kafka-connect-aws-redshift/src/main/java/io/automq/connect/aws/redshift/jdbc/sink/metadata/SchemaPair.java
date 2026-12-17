package io.automq.connect.aws.redshift.jdbc.sink.metadata;

import org.apache.kafka.connect.data.Schema;

import java.util.Objects;

public class SchemaPair {
    public final Schema keySchema;
    public final Schema valueSchema;

    public SchemaPair(Schema keySchema, Schema valueSchema) {
        this.keySchema = keySchema;
        this.valueSchema = valueSchema;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        } else if (o != null && this.getClass() == o.getClass()) {
            SchemaPair that = (SchemaPair) o;
            return Objects.equals(this.keySchema, that.keySchema)
                && Objects.equals(this.valueSchema, that.valueSchema);
        } else {
            return false;
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.keySchema, this.valueSchema);
    }

    @Override
    public String toString() {
        return String.format("<SchemaPair: %s, %s>", this.keySchema, this.valueSchema);
    }
}
