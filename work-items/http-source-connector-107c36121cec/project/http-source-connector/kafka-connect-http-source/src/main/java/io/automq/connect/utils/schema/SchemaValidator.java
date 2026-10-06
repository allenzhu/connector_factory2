package io.automq.connect.utils.schema;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;

@FunctionalInterface
public interface SchemaValidator {
    public void validate(Schema var1, Schema var2) throws InvalidSchemaChangeException;

    public default SchemaValidator and(SchemaValidator other) {
        if (other == this || other == null) {
            return this;
        }
        SchemaValidator first = this;
        return (newSchema, previous) -> {
            first.validate(newSchema, previous);
            other.validate(newSchema, previous);
        };
    }

    public default SchemaValidator or(SchemaValidator other) {
        if (other == this || other == null) {
            return this;
        }
        SchemaValidator first = this;
        return (newSchema, previous) -> {
            try {
                first.validate(newSchema, previous);
            } catch (ConnectException e1) {
                try {
                    other.validate(newSchema, previous);
                } catch (ConnectException e2) {
                    throw e1;
                }
            }
        };
    }
}
