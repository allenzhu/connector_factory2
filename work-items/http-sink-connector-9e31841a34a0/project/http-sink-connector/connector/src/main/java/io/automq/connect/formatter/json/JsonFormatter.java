package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.Formatter;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.json.JsonConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JsonFormatter implements Formatter {
    public static final String NAME = "json";
    private static final Logger log = LoggerFactory.getLogger(JsonFormatter.class);
    private final JsonFormatterConfig config;
    private final JsonConverter keyConverter;
    private final JsonConverter valueConverter;

    public JsonFormatter(JsonFormatterConfig config) {
        this.config = config;
        this.keyConverter = new JsonConverter();
        this.keyConverter.configure(config.values(), true);
        this.valueConverter = new JsonConverter();
        this.valueConverter.configure(config.values(), false);
        log.info("{} is configured", (Object) NAME);
    }

    public byte[] formatKey(String topic, Schema schema, Object value) throws ConnectException {
        return this.keyConverter.fromConnectData(topic, schema, value);
    }

    public byte[] formatValue(String topic, Schema schema, Object value) throws ConnectException {
        return this.valueConverter.fromConnectData(topic, schema, value);
    }

    public JsonFormatterConfig config() {
        return this.config;
    }
}
