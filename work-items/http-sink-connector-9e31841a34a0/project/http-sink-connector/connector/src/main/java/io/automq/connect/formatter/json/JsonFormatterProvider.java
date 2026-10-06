package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.Formatter;
import io.automq.connect.formatter.api.FormatterProvider;
import io.automq.connect.utils.ConfigKeys;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;

import java.util.Map;

public class JsonFormatterProvider implements FormatterProvider {
    public String name() {
        return "json";
    }

    public Class<JsonFormatter> formatterClass() {
        return JsonFormatter.class;
    }

    public ConfigKeys configs() {
        return JsonFormatterConfig.configKeys();
    }

    public Formatter create(Map<String, ?> properties) throws ConnectException, ConfigException {
        JsonFormatterConfig config = new JsonFormatterConfig(properties);
        return new JsonFormatter(config);
    }
}
