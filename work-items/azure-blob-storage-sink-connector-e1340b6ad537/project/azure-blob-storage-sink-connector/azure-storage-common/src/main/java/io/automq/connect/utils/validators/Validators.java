package io.automq.connect.utils.validators;

import io.automq.connect.utils.Strings;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;

public final class Validators {
    private Validators() {
    }

    public static ComposeableValidator pattern(String pattern) {
        Pattern compiled = Pattern.compile(pattern);
        return validator(
                value -> value != null && compiled.matcher(value.toString()).matches(),
                "Must match pattern " + pattern);
    }

    public static <E extends Enum<E>> ComposeableValidator oneOf(Class<E> enumClass) {
        return oneOfLowercase(enumClass);
    }

    public static <E extends Enum<E>> ComposeableValidator oneOfLowercase(Class<E> enumClass) {
        return oneOf(enumClass, Strings::toLowerCase);
    }

    public static <E extends Enum<E>> ComposeableValidator oneOfUppercase(Class<E> enumClass) {
        return oneOf(enumClass, Strings::toUpperCase);
    }

    public static ComposeableValidator oneStringOf(
            Iterable<String> allowedValues, boolean matchCase) {
        Set<String> values = new LinkedHashSet<>();
        allowedValues.forEach(values::add);
        return validator(
                value -> {
                    if (value == null) {
                        return false;
                    }
                    String candidate = value.toString();
                    return matchCase
                            ? values.contains(candidate)
                            : values.stream().anyMatch(item -> item.equalsIgnoreCase(candidate));
                },
                "Must be one of " + values);
    }

    public static ComposeableValidator validUri(String... schemes) {
        Set<String> allowedSchemes = new LinkedHashSet<>(Arrays.asList(schemes));
        return validator(
                value -> {
                    if (value == null) {
                        return false;
                    }
                    try {
                        URI uri = URI.create(value.toString());
                        return uri.getScheme() != null && allowedSchemes.contains(uri.getScheme());
                    } catch (IllegalArgumentException e) {
                        return false;
                    }
                },
                "Must be a valid URI with scheme " + allowedSchemes);
    }

    private static <E extends Enum<E>> ComposeableValidator oneOf(
            Class<E> enumClass, java.util.function.Function<String, String> conversion) {
        Set<String> values = new LinkedHashSet<>();
        for (E value : enumClass.getEnumConstants()) {
            values.add(conversion.apply(value.name()));
        }
        return validator(
                value -> value != null && values.contains(value.toString()),
                "Must be one of " + values);
    }

    private static ComposeableValidator validator(Predicate<Object> predicate, String message) {
        return new ComposeableValidator() {
            @Override
            public void ensureValid(String name, Object value) {
                if (!predicate.test(value)) {
                    throw new ConfigException(name, value, message);
                }
            }

            @Override
            public String toString() {
                return message;
            }
        };
    }

    private static ComposeableValidator anyOf(ConfigDef.Validator... validators) {
        List<ConfigDef.Validator> choices = new ArrayList<>();
        for (ConfigDef.Validator validator : validators) {
            if (validator != null) {
                choices.add(validator);
            }
        }
        return new ComposeableValidator() {
            @Override
            public void ensureValid(String name, Object value) {
                for (ConfigDef.Validator choice : choices) {
                    try {
                        choice.ensureValid(name, value);
                        return;
                    } catch (RuntimeException ignored) {
                        // Try the next alternative validator.
                    }
                }
                throw new ConfigException(name, value, "Must satisfy one of " + choices);
            }
        };
    }

    public interface ComposeableValidator extends ConfigDef.Validator {
        default ComposeableValidator or(ConfigDef.Validator other) {
            return Validators.anyOf(this, other);
        }
    }
}
