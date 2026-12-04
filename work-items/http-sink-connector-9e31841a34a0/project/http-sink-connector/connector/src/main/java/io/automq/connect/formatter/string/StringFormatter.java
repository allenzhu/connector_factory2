package io.automq.connect.formatter.string;

import io.automq.connect.formatter.api.Formatter;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Values;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

public class StringFormatter implements Formatter {
    public static final String NAME = "string";
    private static final Logger log = LoggerFactory.getLogger(StringFormatter.class);
    private final StringFormatterConfig config;

    public StringFormatter(StringFormatterConfig config) {
        this.config = config;
        log.info(
                "StringFormatter is configured. Record values will be converted to a UTF-8 String"
                        + " using org.apache.kafka.connect.data.Values.convertToString()");
    }

    public byte[] formatValue(String topic, Schema schema, Object value) throws ConnectException {
        return value != null
                ? Values.convertToString((Schema) schema, (Object) value)
                .getBytes(StandardCharsets.UTF_8)
                : null;
    }

    public StringFormatterConfig config() {
        return this.config;
    }
}
