package io.automq.connect.cloud.storage.source.format;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

import java.util.Map;

public class ByteArrayConverter implements Converter {
    public void configure(Map<String, ?> configs, boolean isKey) {
    }

    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        if (schema != null && schema.type() != Schema.Type.BYTES) {
            throw new DataException(
                "Invalid schema type for ByteArrayConverter: " + schema.type().toString());
        }
        if (value != null && !(value instanceof byte[])) {
            throw new DataException(
                "ByteArrayConverter is not compatible with objects of type "
                    + value.getClass());
        }
        return (byte[]) value;
    }

    public SchemaAndValue toConnectData(String topic, byte[] value) {
        return new SchemaAndValue(Schema.OPTIONAL_BYTES_SCHEMA, (Object) value);
    }
}
