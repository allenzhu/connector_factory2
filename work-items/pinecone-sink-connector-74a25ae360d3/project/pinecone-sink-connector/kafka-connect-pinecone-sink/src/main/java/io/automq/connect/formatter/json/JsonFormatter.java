package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.Formatter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.json.JsonConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class JsonFormatter implements Formatter {
    private static final Logger LOG = LoggerFactory.getLogger(JsonFormatter.class);
    private final JsonConverter valueConverter = new JsonConverter();

    JsonFormatter(JsonFormatterConfig config) {
        valueConverter.configure(config.values(), false);
        LOG.info("json is configured");
    }

    @Override
    public byte[] formatValue(String topic, Schema schema, Object value) {
        return valueConverter.fromConnectData(topic, schema, value);
    }
}
