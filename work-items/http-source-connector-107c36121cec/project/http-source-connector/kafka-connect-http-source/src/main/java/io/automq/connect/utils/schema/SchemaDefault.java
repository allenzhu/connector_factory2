package io.automq.connect.utils.schema;

import org.apache.kafka.connect.data.Schema;

@FunctionalInterface
public interface SchemaDefault {
    public static final Object NONE =
            new Object() {

                public String toString() {
                    return "<NONE>";
                }
            };

    public Object computeDefault(FieldPath var1, Schema var2);

    public default SchemaDefault or(SchemaDefault other) {
        if (other == this || other == null) {
            return this;
        }
        SchemaDefault first = this;
        return (path, type) -> {
            Object result = first.computeDefault(path, type);
            if (result == null) {
                result = other.computeDefault(path, type);
            }
            return result;
        };
    }
}
