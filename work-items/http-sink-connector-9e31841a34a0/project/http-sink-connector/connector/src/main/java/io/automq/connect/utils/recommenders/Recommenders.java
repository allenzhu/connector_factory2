package io.automq.connect.utils.recommenders;

import org.apache.kafka.common.config.ConfigDef;

import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public final class Recommenders {
    private Recommenders() {
    }

    public static ConfigDef.Recommender visibleIf(String key, Predicate<Object> predicate) {
        return visibleIf(key, predicate, ValidValuesCallback.EMPTY);
    }

    public static ConfigDef.Recommender visibleIf(String key, Set<Object> values) {
        return visibleIf(key, values::contains);
    }

    public static ConfigDef.Recommender visibleIf(String key, Object value) {
        return visibleIf(key, v -> value == null ? v == null : value.equals(v));
    }

    public static ConfigDef.Recommender visibleIf(
            String key, Object value, ValidValuesCallback callback) {
        return visibleIf(key, v -> value == null ? v == null : value.equals(v), callback);
    }

    public static ConfigDef.Recommender visibleIf(
            String key, Object value, ConfigDef.Recommender recommender) {
        return visibleIf(key, v -> value == null ? v == null : value.equals(v), recommender);
    }

    public static ConfigDef.Recommender visibleIf(
            String key, Predicate<Object> predicate, ConfigDef.Recommender recommender) {
        return new ConfigDef.Recommender() {
            @Override
            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return recommender == null
                        ? Collections.emptyList()
                        : recommender.validValues(name, parsedConfig);
            }

            @Override
            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return predicate.test(parsedConfig.get(key));
            }
        };
    }

    public static ConfigDef.Recommender visibleIf(
            String key, Predicate<Object> predicate, ValidValuesCallback callback) {
        return new ConfigDef.Recommender() {
            @Override
            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return callback.validValues(name, parsedConfig);
            }

            @Override
            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return predicate.test(parsedConfig.get(key));
            }
        };
    }

    @SafeVarargs
    public static ConfigDef.Recommender enumValues(Class<?> type, Enum<?>... values) {
        Enum<?>[] defaults = (Enum<?>[]) type.getEnumConstants();
        return anyOf(
                values.length == 0 ? Arrays.asList(defaults) : Arrays.asList(values),
                value -> value.toString().toLowerCase());
    }

    public static ConfigDef.Recommender enumValues(
            Class<?> type, VisibleCallback visible, Enum<?>... values) {
        ConfigDef.Recommender base = enumValues(type, values);
        return visibleIf("__unused__", value -> true, base) == null
                ? base
                : new ConfigDef.Recommender() {
            public List<Object> validValues(String name, Map<String, Object> config) {
                return base.validValues(name, config);
            }

            public boolean visible(String name, Map<String, Object> config) {
                return visible.visible(name, config);
            }
        };
    }

    public static ConfigDef.Recommender enumValues(
            Class<?> type,
            VisibleCallback visible,
            Function<String, String> formatter,
            Enum<?>... values) {
        Enum<?>[] defaults = (Enum<?>[]) type.getEnumConstants();
        List<Enum<?>> source = values.length == 0 ? Arrays.asList(defaults) : Arrays.asList(values);
        return new ConfigDef.Recommender() {
            public List<Object> validValues(String name, Map<String, Object> config) {
                return source.stream()
                        .map(v -> formatter.apply(v.toString()))
                        .map(v -> (Object) v)
                        .collect(Collectors.toList());
            }

            public boolean visible(String name, Map<String, Object> config) {
                return visible.visible(name, config);
            }
        };
    }

    public static <T, V> ConfigDef.Recommender anyOf(Iterable<T> values, Function<T, V> mapper) {
        List<Object> mapped = new ArrayList<>();
        for (T value : values) {
            mapped.add(mapper.apply(value));
        }
        return anyOf(mapped);
    }

    public static ConfigDef.Recommender anyOf(Iterable<?> values) {
        List<Object> list = new ArrayList<>();
        values.forEach(list::add);
        // Avoid resolving back to this Iterable overload; the varargs overload
        // owns the immutable recommendation callback implementation.
        return anyOf(list.toArray());
    }

    public static ConfigDef.Recommender anyOf(Object... values) {
        List<Object> list = Arrays.asList(values);
        return new ConfigDef.Recommender() {
            public List<Object> validValues(String name, Map<String, Object> config) {
                return list;
            }

            public boolean visible(String name, Map<String, Object> config) {
                return true;
            }
        };
    }

    public static ConfigDef.Recommender charset() {
        return charset(VisibleCallback.ALWAYS_VISIBLE);
    }

    public static ConfigDef.Recommender charset(VisibleCallback visible) {
        return charset(visible, Charset.availableCharsets().keySet());
    }

    public static ConfigDef.Recommender charset(VisibleCallback visible, String... values) {
        return charset(visible, Arrays.asList(values));
    }

    public static ConfigDef.Recommender charset(VisibleCallback visible, Iterable<String> values) {
        List<Object> list = new ArrayList<>();
        values.forEach(list::add);
        return new ConfigDef.Recommender() {
            public List<Object> validValues(String name, Map<String, Object> config) {
                return list;
            }

            public boolean visible(String name, Map<String, Object> config) {
                return visible.visible(name, config);
            }
        };
    }
}
