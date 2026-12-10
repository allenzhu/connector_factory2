package io.automq.connect.formatter.api;

import org.apache.kafka.connect.data.Schema;

public interface Formatter {
    byte[] formatKey(String topic, Schema schema, Object value);

    byte[] formatValue(String topic, Schema schema, Object value);
}
