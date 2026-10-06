package io.automq.connect.utils.recommenders;

import io.automq.connect.utils.Strings;
import io.automq.connect.utils.collect.ImmutableList;

import org.apache.kafka.common.config.ConfigDef;

import java.nio.charset.Charset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

public class Recommenders {
    private Recommenders() {}

    public static ConfigDef.Recommender visibleIf(
            String configKey, Predicate<Object> enabledPredicate) {
        return new VisibleIfRecommender(configKey, enabledPredicate, ValidValuesCallback.EMPTY);
    }

    public static ConfigDef.Recommender visibleIf(String configKey, Set<Object> allowedValues) {
        return new VisibleIfRecommender(
                configKey, allowedValues::contains, ValidValuesCallback.EMPTY);
    }

    public static ConfigDef.Recommender visibleIf(String configKey, Object value) {
        return Recommenders.visibleIf(configKey, value, ValidValuesCallback.EMPTY);
    }

    public static ConfigDef.Recommender visibleIf(
            String configKey, Object value, ValidValuesCallback validValuesCallback) {
        return new VisibleIfRecommender(configKey, value, validValuesCallback);
    }

    public static ConfigDef.Recommender visibleIf(
            String configKey, Object value, ConfigDef.Recommender validValuesRecommender) {
        ValidValuesCallback validValuesCallback =
                validValuesRecommender != null
                        ? (arg_0, arg_1) ->
                                ((ConfigDef.Recommender) validValuesRecommender)
                                        .validValues(arg_0, arg_1)
                        : ValidValuesCallback.EMPTY;
        return Recommenders.visibleIf(configKey, value, validValuesCallback);
    }

    public static ConfigDef.Recommender visibleIf(
            String configKey,
            Predicate<Object> enabledPredicate,
            ConfigDef.Recommender validValuesRecommender) {
        ValidValuesCallback validValuesCallback =
                validValuesRecommender != null
                        ? (arg_0, arg_1) ->
                                ((ConfigDef.Recommender) validValuesRecommender)
                                        .validValues(arg_0, arg_1)
                        : ValidValuesCallback.EMPTY;
        return new VisibleIfRecommender(configKey, enabledPredicate, validValuesCallback);
    }

    public static <T extends Enum> ConfigDef.Recommender enumValues(
            Class<T> enumClass, T... excludes) {
        return Recommenders.enumValues(
                enumClass, (VisibleCallback) VisibleCallback.ALWAYS_VISIBLE, excludes);
    }

    public static <T extends Enum> ConfigDef.Recommender enumValues(
            Class<T> enumClass, VisibleCallback visible, T... excludes) {
        return Recommenders.enumValues(
                enumClass, (VisibleCallback) visible, Strings::toLowerCase, excludes);
    }

    public static <T extends Enum> ConfigDef.Recommender enumValues(
            Class<T> enumClass,
            VisibleCallback visible,
            Function<String, String> conversion,
            T... excludes) {
        Function<String, String> converter = conversion != null ? conversion : Strings::toLowerCase;
        return new EnumRecommender(
                enumClass,
                converter,
                visible != null ? visible : VisibleCallback.ALWAYS_VISIBLE,
                excludes);
    }

    public static <T, V> ConfigDef.Recommender anyOf(
            Iterable<T> allowedValues, Function<T, V> mapping) {
        List values =
                StreamSupport.stream(allowedValues.spliterator(), false)
                        .map(mapping)
                        .collect(Collectors.toList());
        return Recommenders.anyOf(values);
    }

    public static ConfigDef.Recommender anyOf(Iterable<?> allowedValues) {
        final List<Object> values = ImmutableList.copyOf(allowedValues);
        return new ConfigDef.Recommender() {

            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return values;
            }

            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return true;
            }
        };
    }

    public static ConfigDef.Recommender anyOf(Object... allowedValues) {
        return Recommenders.anyOf(ImmutableList.copyOf(allowedValues));
    }

    public static ConfigDef.Recommender charset() {
        return Recommenders.charset(
                VisibleCallback.ALWAYS_VISIBLE, Charset.availableCharsets().keySet());
    }

    public static ConfigDef.Recommender charset(VisibleCallback visible) {
        return Recommenders.charset(visible, Charset.availableCharsets().keySet());
    }

    public static ConfigDef.Recommender charset(VisibleCallback visible, String... charsets) {
        return Recommenders.charset(visible, ImmutableList.copyOf(charsets));
    }

    public static ConfigDef.Recommender charset(
            VisibleCallback visible, Iterable<String> charsets) {
        return new CharsetRecommender(charsets, visible);
    }
}
