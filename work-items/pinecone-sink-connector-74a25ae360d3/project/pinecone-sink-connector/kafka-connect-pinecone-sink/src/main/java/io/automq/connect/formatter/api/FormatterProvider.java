package io.automq.connect.formatter.api;

import io.automq.connect.utils.ConfigKeys;
import java.util.Map;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;

public interface FormatterProvider {
    default public String name() {
        return this.formatterClass().getName();
    }

    public Class<? extends Formatter> formatterClass();

    public ConfigKeys configs();

    public Formatter create(Map<String, ?> var1) throws ConnectException, ConfigException;
}

