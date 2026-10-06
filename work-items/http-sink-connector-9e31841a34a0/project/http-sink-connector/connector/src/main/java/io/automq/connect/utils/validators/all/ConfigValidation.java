package io.automq.connect.utils.validators.all;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Adds cross-field validation on top of Kafka Connect's ConfigDef validation. */
public class ConfigValidation implements ConfigValidationResult {
    protected final ConfigDef configDef;
    protected final List<ConfigValidator> validators;
    protected final Map<String, String> originals;
    protected final Map<String, ConfigValue> valuesByKey = new HashMap<>();
    protected final Map<String, Object> parsedConfig = new LinkedHashMap<>();

    public ConfigValidation(
            ConfigDef configDef,
            Map<String, String> connectorConfigs,
            ConfigValidator... validators) {
        this.configDef = Objects.requireNonNull(configDef, "configDef");
        this.originals =
                new LinkedHashMap<>(Objects.requireNonNull(connectorConfigs, "connectorConfigs"));
        this.validators = List.of(Objects.requireNonNull(validators, "validators"));
        for (ConfigValidator validator : this.validators) {
            Objects.requireNonNull(validator, "config validator");
        }
    }

    public final Config validate() {
        validateIndividualConfigs();
        callValidators();
        performValidation();
        return new Config(new ArrayList<>(valuesByKey.values()));
    }

    protected void validateIndividualConfigs() {
        configDef.validate(originals).stream()
                .filter(Objects::nonNull)
                .forEach(this::addConfigValue);
    }

    protected void addConfigValue(ConfigValue value) {
        valuesByKey.put(value.name(), value);
        parsedConfig.put(value.name(), value.value());
    }

    protected void callValidators() {
        validators.forEach(validator -> validator.ensureValid(parsedConfig, this));
    }

    protected void performValidation() {
        // Hook retained for compatibility with the original utility API.
    }

    protected ConfigValue newConfigValue(String key) {
        return new ConfigValue(key, originals.get(key), new ArrayList<>(), new ArrayList<>());
    }

    protected Map<String, String> originals() {
        return originals;
    }

    @Override
    public void recordError(String message, String key) {
        Objects.requireNonNull(key, "key");
        if (key.isBlank() || message == null || message.isBlank()) {
            return;
        }
        valuesByKey.computeIfAbsent(key, this::newConfigValue).addErrorMessage(message);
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
