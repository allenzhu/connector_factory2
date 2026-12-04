package io.automq.connect.formatter.api;

import io.automq.connect.utils.collect.ImmutableList;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Collection;
import java.util.List;
import java.util.Map;

public class AvailableFormatters implements ConfigDef.Recommender, ConfigDef.Validator {
    private final List<String> allowedValues;
    private final List<String> recommendedValues;
    private final ConfigDef.Validator validator;
    private final ConfigDef.Recommender recommender;

    public AvailableFormatters(Collection<String> values) {
        this(values, values);
    }

    public AvailableFormatters(
            Collection<String> allowedValues, Collection<String> recommendedValues) {
        this.allowedValues = ImmutableList.copyOf(allowedValues);
        this.recommendedValues = ImmutableList.copyOf(recommendedValues);
        this.recommender = Recommenders.anyOf(this.recommendedValues);
        this.validator = Validators.oneOf(this.allowedValues);
    }

    public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
        return this.recommender.validValues(name, parsedConfig);
    }

    public boolean visible(String name, Map<String, Object> parsedConfig) {
        return this.recommender.visible(name, parsedConfig);
    }

    public void ensureValid(String name, Object value) {
        this.validator.ensureValid(name, value);
    }

    public List<String> allowedValues() {
        return this.allowedValues;
    }

    public List<String> recommendedValues() {
        return this.recommendedValues;
    }

    public String toString() {
        return this.validator.toString();
    }
}
