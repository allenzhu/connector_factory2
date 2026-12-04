package io.automq.connect.utils.validators;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.StreamSupport;

public final class Validators {
    private Validators() {
    }

    public static ConfigDef.Validator oneOf(String... allowedValues) {
        Set<String> values = new LinkedHashSet<>(Arrays.asList(allowedValues));
        return oneStringOf(values, true);
    }

    public static ConfigDef.Validator oneStringOf(
            Iterable<String> allowedValues, boolean matchCase) {
        Set<String> values = new LinkedHashSet<>();
        StreamSupport.stream(allowedValues.spliterator(), false).forEach(values::add);
        return new ConfigDef.Validator() {
            @Override
            public void ensureValid(String name, Object value) {
                boolean valid =
                        value != null
                                && values.stream()
                                .anyMatch(
                                        candidate ->
                                                matchCase
                                                        ? candidate.equals(value.toString())
                                                        : candidate.equalsIgnoreCase(
                                                        value.toString()));
                if (!valid) {
                    throw new ConfigException(name, value, "Must be one of " + values);
                }
            }

            @Override
            public String toString() {
                return "one of " + values;
            }
        };
    }
}
