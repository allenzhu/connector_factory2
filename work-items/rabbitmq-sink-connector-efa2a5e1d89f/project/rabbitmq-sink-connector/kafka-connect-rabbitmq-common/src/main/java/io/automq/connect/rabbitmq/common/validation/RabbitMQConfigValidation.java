package io.automq.connect.rabbitmq.common.validation;

import java.util.List;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;

public final class RabbitMQConfigValidation {
    private RabbitMQConfigValidation() {
    }

    public static boolean hasErrors(Config config) {
        return config.configValues().stream().anyMatch(value -> !value.errorMessages().isEmpty());
    }

    public static void addError(Config config, String key, String message) {
        ConfigValue value = find(config.configValues(), key);
        if (value != null) {
            value.addErrorMessage(message);
        }
    }

    private static ConfigValue find(List<ConfigValue> values, String key) {
        return values.stream().filter(value -> key.equals(value.name())).findFirst().orElse(null);
    }
}
