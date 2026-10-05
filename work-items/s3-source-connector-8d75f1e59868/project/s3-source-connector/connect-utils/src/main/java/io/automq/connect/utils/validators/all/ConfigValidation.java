package io.automq.connect.utils.validators.all;

import io.automq.connect.utils.Strings;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class ConfigValidation implements ConfigValidationResult {
    protected final ConfigDef configDef;
    protected final List<ConfigValidator> validators;
    protected final Map<String, String> originals;
    protected final Map<String, ConfigValue> valuesByKey = new LinkedHashMap<>();
    protected final Map<String, Object> parsedConfig = new LinkedHashMap<>();

    public ConfigValidation(
        ConfigDef configDef,
        Map<String, String> connectorConfigs,
        ConfigValidator... validators) {
        this.configDef = Objects.requireNonNull(configDef);
        this.originals = Map.copyOf(Objects.requireNonNull(connectorConfigs));
        this.validators = List.of(Objects.requireNonNull(validators));
    }

    public final Config validate() {
        configDef.validate(originals).stream()
                 .filter(Objects::nonNull)
                 .forEach(this::addConfigValue);
        validators.forEach(validator -> validator.ensureValid(parsedConfig, this));
        performValidation();
        return new Config(new ArrayList<>(valuesByKey.values()));
    }

    protected void performValidation() {
    }

    protected Map<String, String> originals() {
        return originals;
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
                name ->
                    new ConfigValue(
                        name,
                        originals.get(name),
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

    private void addConfigValue(ConfigValue value) {
        valuesByKey.put(value.name(), value);
        parsedConfig.put(value.name(), value.value());
    }

    @FunctionalInterface
    public interface ConfigValidator {
        void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result);
    }
}
