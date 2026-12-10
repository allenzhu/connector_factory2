package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.FormatterProvider;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;

public class JsonFormatterProvider implements FormatterProvider {
    @Override
    public String name() {
        return "json";
    }

    @Override
    public Class<JsonFormatter> formatterClass() {
        return JsonFormatter.class;
    }

    @Override
    public ConfigDef configs() {
        return JsonFormatterConfig.config();
    }

    @Override
    public JsonFormatter create(Map<String, ?> properties) {
        return new JsonFormatter(new JsonFormatterConfig(properties));
    }
}
