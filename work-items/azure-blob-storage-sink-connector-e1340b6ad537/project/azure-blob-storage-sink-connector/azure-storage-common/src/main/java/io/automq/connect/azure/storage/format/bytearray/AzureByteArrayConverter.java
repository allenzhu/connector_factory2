package io.automq.connect.azure.storage.format.bytearray;

import java.io.InputStream;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.connect.components.Versioned;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Schema.Type;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

public class AzureByteArrayConverter implements Converter, Versioned {
    private static final String VERSION = loadKafkaVersion();

    public void configure(Map<String, ?> configs, boolean isKey) {
    }

    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        if (schema != null && schema.type() != Type.BYTES) {
            throw new DataException("Invalid schema type for ByteArrayConverter: " + schema.type().toString());
        } else if (value != null && !(value instanceof byte[])) {
            throw new DataException("ByteArrayConverter is not compatible with objects of type " + value.getClass());
        } else {
            return (byte[])value;
        }
    }

    public SchemaAndValue toConnectData(String topic, byte[] value) {
        throw new UnsupportedOperationException("AzureStorageSinkConnector ByteArrayFormat should be use as sink only");
    }

    public String version() {
        return VERSION;
    }

    private static String loadKafkaVersion() {
        Properties props = new Properties();

        try (InputStream in = AzureByteArrayConverter.class.getResourceAsStream("/kafka/kafka-version.properties")) {
            if (in != null) {
                props.load(in);
            }
        } catch (Exception var14) {
        }

        return props.getProperty("version", "unknown").trim();
    }
}
