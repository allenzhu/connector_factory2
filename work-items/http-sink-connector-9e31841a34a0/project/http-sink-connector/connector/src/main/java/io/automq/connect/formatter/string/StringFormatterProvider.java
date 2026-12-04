package io.automq.connect.formatter.string;

import io.automq.connect.formatter.api.Formatter;
import io.automq.connect.formatter.api.FormatterProvider;
import io.automq.connect.utils.ConfigKeys;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;

import java.util.Map;

public class StringFormatterProvider implements FormatterProvider {
    public String name() {
        return "string";
    }

    public Class<StringFormatter> formatterClass() {
        return StringFormatter.class;
    }

    public ConfigKeys configs() {
        return StringFormatterConfig.configKeys();
    }

    public Formatter create(Map<String, ?> properties) throws ConnectException, ConfigException {
        StringFormatterConfig config = new StringFormatterConfig(properties);
        return new StringFormatter(config);
    }
}
