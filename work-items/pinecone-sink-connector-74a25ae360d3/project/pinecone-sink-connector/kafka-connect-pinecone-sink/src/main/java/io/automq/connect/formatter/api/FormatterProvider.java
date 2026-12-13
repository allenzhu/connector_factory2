package io.automq.connect.formatter.api;

import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;

public interface FormatterProvider {
    String name();

    Class<? extends Formatter> formatterClass();

    ConfigDef configs();

    Formatter create(Map<String, ?> properties);
}
