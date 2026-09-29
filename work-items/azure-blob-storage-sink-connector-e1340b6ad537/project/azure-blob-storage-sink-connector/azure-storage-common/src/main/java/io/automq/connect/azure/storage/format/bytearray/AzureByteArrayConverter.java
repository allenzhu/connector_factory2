package io.automq.connect.azure.storage.format.bytearray;

import org.apache.kafka.connect.components.Versioned;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Properties;

public class AzureByteArrayConverter implements Converter, Versioned {
    private static final String VERSION = AzureByteArrayConverter.loadKafkaVersion();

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
        throw new UnsupportedOperationException(
                "AzureStorageSinkConnector ByteArrayFormat should be use as sink only");
    }

    public String version() {
        return VERSION;
    }

    private static String loadKafkaVersion() {
        Properties props = new Properties();
        try (InputStream in =
                AzureByteArrayConverter.class.getResourceAsStream(
                        "/kafka/kafka-version.properties");) {
            if (in != null) {
                props.load(in);
            }
        } catch (IOException ignored) {
            return "unknown";
        }
        return props.getProperty("version", "unknown").trim();
    }
}
