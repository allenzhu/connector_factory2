package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.Formatter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.json.JsonConverter;

public class JsonFormatter implements Formatter {
    private final JsonConverter keyConverter = new JsonConverter();
    private final JsonConverter valueConverter = new JsonConverter();

    public JsonFormatter(JsonFormatterConfig config) {
        keyConverter.configure(config.values(), true);
        valueConverter.configure(config.values(), false);
    }

    @Override
    public byte[] formatKey(String topic, Schema schema, Object value) {
        return keyConverter.fromConnectData(topic, schema, value);
    }

    @Override
    public byte[] formatValue(String topic, Schema schema, Object value) {
        return valueConverter.fromConnectData(topic, schema, value);
    }
}
