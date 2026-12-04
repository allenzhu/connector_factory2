package io.automq.connect.replicator.util;

import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.HeaderConverter;
import org.apache.kafka.common.config.ConfigDef;

public final class ByteArrayConverter implements Converter, HeaderConverter {
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
    }

    @Override
    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        return value == null ? null : (byte[]) value;
    }

    @Override
    public SchemaAndValue toConnectData(String topic, byte[] value) {
        return value == null ? SchemaAndValue.NULL : new SchemaAndValue(Schema.BYTES_SCHEMA, value);
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public byte[] fromConnectHeader(String topic, String headerKey, Schema schema, Object value) {
        return value == null ? null : (byte[]) value;
    }

    @Override
    public SchemaAndValue toConnectHeader(String topic, String headerKey, byte[] value) {
        return value == null ? SchemaAndValue.NULL : new SchemaAndValue(Schema.BYTES_SCHEMA, value);
    }

    @Override
    public void close() {
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }
}
