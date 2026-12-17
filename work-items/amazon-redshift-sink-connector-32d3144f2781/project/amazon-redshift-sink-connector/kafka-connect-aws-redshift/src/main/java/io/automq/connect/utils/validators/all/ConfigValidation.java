package io.automq.connect.utils.validators.all;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public abstract class ConfigValidation implements ConfigValidationResult {
    private final ConfigDef definition;
    private final Map<String, String> originals;
    private final List<ConfigValidator> validators;
    private final Map<String, ConfigValue> values = new LinkedHashMap<>();
    protected final Map<String, Object> parsedConfig = new LinkedHashMap<>();

    protected ConfigValidation(
        ConfigDef definition, Map<String, String> properties, ConfigValidator... validators) {
        this.definition = definition;
        this.originals = Collections.unmodifiableMap(new LinkedHashMap<>(properties));
        this.validators = List.of(validators);
    }

    protected Map<String, String> originals() {
        return originals;
    }

    public final Config validate() {
        values.clear();
        parsedConfig.clear();
        for (ConfigValue value : definition.validate(originals)) {
            values.put(value.name(), value);
            parsedConfig.put(value.name(), value.value());
        }
        for (ConfigValidator validator : validators) {
            validator.ensureValid(parsedConfig, this);
        }
        performValidation();
        return new Config(new ArrayList<>(values.values()));
    }

    protected abstract void performValidation();

    @Override
    public boolean isValid(String key) {
        ConfigValue value = values.get(key);
        return value == null || value.errorMessages().isEmpty();
    }

    @Override
    public void recordError(String message, String key) {
        if (!key.isBlank() && message != null && !message.isBlank()) {
            ConfigValue value =
                values.computeIfAbsent(
                    key,
                    name ->
                        new ConfigValue(
                            name,
                            originals.get(name),
                            new ArrayList<>(),
                            new ArrayList<>()));
            value.addErrorMessage(message);
        }
    }

    @FunctionalInterface
    public interface ConfigValidator {
        void ensureValid(Map<String, Object> values, ConfigValidationResult result);
    }
}
