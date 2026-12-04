package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.Formatter;
import io.automq.connect.formatter.api.FormatterProvider;
import java.util.Map;

public final class JsonFormatterProvider implements FormatterProvider {
    @Override
    public String name() {
        return "json";
    }

    @Override
    public Class<JsonFormatter> formatterClass() {
        return JsonFormatter.class;
    }

    @Override
    public Formatter create(Map<String, ?> properties) {
        return new JsonFormatter(new JsonFormatterConfig(properties));
    }
}
