package io.automq.connect.utils.recommenders;

import io.automq.connect.utils.Strings;

import org.apache.kafka.common.config.ConfigDef;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

public final class Recommenders {
    private Recommenders() {
    }

    public static ConfigDef.Recommender anyOf(Object... allowedValues) {
        return fixedValues(Arrays.asList(allowedValues));
    }

    public static ConfigDef.Recommender anyOf(Iterable<?> allowedValues) {
        return fixedValues(allowedValues);
    }

    public static <T, V> ConfigDef.Recommender anyOf(
            Iterable<T> allowedValues, Function<T, V> mapping) {
        List<Object> mapped = new ArrayList<>();
        for (T value : allowedValues) {
            mapped.add(mapping.apply(value));
        }
        return fixedValues(mapped);
    }

    @SafeVarargs
    public static <T extends Enum<T>> ConfigDef.Recommender enumValues(
            Class<T> enumClass, T... excludedValues) {
        return enumValues(
                enumClass, VisibleCallback.ALWAYS_VISIBLE, Strings::toLowerCase, excludedValues);
    }

    @SafeVarargs
    public static <T extends Enum<T>> ConfigDef.Recommender enumValues(
            Class<T> enumClass,
            VisibleCallback visible,
            Function<String, String> conversion,
            T... excludedValues) {
        Set<T> excluded = new LinkedHashSet<>(Arrays.asList(excludedValues));
        List<Object> values = new ArrayList<>();
        for (T value : enumClass.getEnumConstants()) {
            if (!excluded.contains(value)) {
                values.add(conversion.apply(value.name()));
            }
        }
        return new ConfigDef.Recommender() {
            @Override
            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return values;
            }

            @Override
            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return visible.visible(name, parsedConfig);
            }
        };
    }

    private static ConfigDef.Recommender fixedValues(Iterable<?> allowedValues) {
        List<Object> values = new ArrayList<>();
        for (Object value : allowedValues) {
            values.add(value);
        }
        return new ConfigDef.Recommender() {
            @Override
            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return values;
            }

            @Override
            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return true;
            }
        };
    }
}
