package io.automq.connect.utils.recommenders;

import org.apache.kafka.common.config.ConfigDef;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

public final class Recommenders {
    private Recommenders() {
    }

    public static ConfigDef.Recommender visibleIf(String configKey, Object expectedValue) {
        return visibleIf(configKey, expectedValue, anyOf());
    }

    public static ConfigDef.Recommender visibleIf(String configKey, Predicate<Object> predicate) {
        return new ConditionalRecommender(configKey, predicate, List.of());
    }

    public static ConfigDef.Recommender visibleIf(
        String configKey, Object expectedValue, ConfigDef.Recommender values) {
        List<Object> validValues =
            values == null ? List.of() : values.validValues(configKey, Map.of());
        return new ConditionalRecommender(configKey, expectedValue::equals, validValues);
    }

    public static ConfigDef.Recommender anyOf(Iterable<?> values) {
        List<Object> copy = new ArrayList<>();
        values.forEach(copy::add);
        return new FixedValuesRecommender(copy);
    }

    public static ConfigDef.Recommender anyOf(Object... values) {
        return new FixedValuesRecommender(Arrays.asList(values));
    }

    private record FixedValuesRecommender(List<Object> values) implements ConfigDef.Recommender {
        @Override
        public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
            return values;
        }

        @Override
        public boolean visible(String name, Map<String, Object> parsedConfig) {
            return true;
        }
    }

    private record ConditionalRecommender(
    String configKey, Predicate<Object> predicate, List<Object> values)
        implements ConfigDef.Recommender {
        @Override
        public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
            return values;
        }

        @Override
        public boolean visible(String name, Map<String, Object> parsedConfig) {
            return predicate.test(parsedConfig.get(configKey));
        }
    }
}
