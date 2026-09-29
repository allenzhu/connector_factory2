package io.automq.connect.utils.validators.all;

import io.automq.connect.utils.Strings;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class ConfigValidation implements ConfigValidationResult {
    private final ConfigDef configDef;
    private final List<ConfigValidator> validators;
    private final Map<String, String> originals;
    private final Map<String, ConfigValue> valuesByKey = new LinkedHashMap<>();
    private final Map<String, Object> parsedConfig = new HashMap<>();

    public ConfigValidation(
            ConfigDef configDef,
            Map<String, String> connectorConfigs,
            ConfigValidator... validators) {
        this.configDef = Objects.requireNonNull(configDef);
        this.originals = Map.copyOf(Objects.requireNonNull(connectorConfigs));
        this.validators = List.of(Objects.requireNonNull(validators));
    }

    public Config validate() {
        for (ConfigValue value : configDef.validate(originals)) {
            if (value != null) {
                valuesByKey.put(value.name(), value);
                parsedConfig.put(value.name(), value.value());
            }
        }
        validators.forEach(validator -> validator.ensureValid(parsedConfig, this));
        return new Config(new ArrayList<>(valuesByKey.values()));
    }

    @Override
    public void recordError(String message, String key) {
        Objects.requireNonNull(key);
        if (!Strings.isNotBlank(key)) {
            return;
        }
        ConfigValue value =
                valuesByKey.computeIfAbsent(
                        key,
                        ignored ->
                                new ConfigValue(
                                        key,
                                        originals.get(key),
                                        new ArrayList<>(),
                                        new ArrayList<>()));
        if (Strings.isNotBlank(message)) {
            value.addErrorMessage(message);
        }
    }

    @Override
    public boolean isValid(String key) {
        ConfigValue value = valuesByKey.get(key);
        return value == null || value.errorMessages().isEmpty();
    }

    @FunctionalInterface
    public interface ConfigValidator {
        void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result);
    }
}
