package io.automq.connect.utils.validators;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

public final class Validators {
    private Validators() {
    }

    public static ConfigDef.Validator between(Number minimum, Number maximum) {
        return ConfigDef.Range.between(minimum, maximum);
    }

    public static ConfigDef.Validator atLeast(Number minimum) {
        return ConfigDef.Range.atLeast(minimum);
    }

    public static ConfigDef.Validator nonEmptyString() {
        return new ConfigDef.NonEmptyString();
    }

    public static ConfigDef.Validator nullOrBlank() {
        return predicate(
            "blank or null", value -> value == null || value.toString().trim().isEmpty());
    }

    public static ConfigDef.Validator beginsWith(String prefix) {
        return predicate(
            "begin with '" + prefix + "'",
            value -> value != null && value.toString().startsWith(prefix));
    }

    public static ConfigDef.Validator instanceOf(Class<?> expectedType) {
        return predicate(
            "be a class implementing " + expectedType.getName(),
            value -> value instanceof Class<?> type && expectedType.isAssignableFrom(type));
    }

    public static <E extends Enum<E>> ConfigDef.Validator oneOf(Class<E> enumType) {
        Set<String> values =
            Arrays.stream(enumType.getEnumConstants())
                  .map(Enum::name)
                  .map(value -> value.toLowerCase(Locale.ROOT))
                  .collect(Collectors.toSet());
        return caseInsensitive(values);
    }

    public static ConfigDef.Validator oneOfAnyCase(String... values) {
        return caseInsensitive(new HashSet<>(Arrays.asList(values)));
    }

    public static ConfigDef.Validator oneStringOf(Iterable<String> values, boolean matchCase) {
        Set<String> allowed =
            StreamSupport.stream(values.spliterator(), false).collect(Collectors.toSet());
        if (matchCase) {
            return predicate(
                "be one of " + allowed,
                value -> value != null && allowed.contains(value.toString()));
        }
        return caseInsensitive(allowed);
    }

    public static ConfigDef.Validator anyOf(ConfigDef.Validator... validators) {
        return new ConfigDef.Validator() {
            @Override
            public void ensureValid(String name, Object value) {
                for (ConfigDef.Validator validator : validators) {
                    try {
                        validator.ensureValid(name, value);
                        return;
                    } catch (ConfigException ignored) {
                        // Try the next accepted representation.
                    }
                }
                throw new ConfigException(name, value, "does not satisfy any accepted form");
            }

            @Override
            public String toString() {
                return "one of the accepted forms";
            }
        };
    }

    public static ConfigDef.Validator validUri(String... schemes) {
        Set<String> allowedSchemes =
            Arrays.stream(schemes)
                  .map(value -> value.toLowerCase(Locale.ROOT))
                  .collect(Collectors.toSet());
        return predicate(
            "be a valid URI using " + allowedSchemes,
            value -> {
                if (value == null) {
                    return false;
                }
                try {
                    URI uri = new URI(value.toString());
                    return uri.getScheme() != null
                        && allowedSchemes.contains(
                        uri.getScheme().toLowerCase(Locale.ROOT));
                } catch (URISyntaxException e) {
                    return false;
                }
            });
    }

    private static ConfigDef.Validator caseInsensitive(Set<String> values) {
        Set<String> normalized =
            values.stream()
                  .map(value -> value.toLowerCase(Locale.ROOT))
                  .collect(Collectors.toSet());
        return predicate(
            "be one of " + values,
            value ->
                value != null
                    && normalized.contains(value.toString().toLowerCase(Locale.ROOT)));
    }

    private static ConfigDef.Validator predicate(String description, Predicate<Object> predicate) {
        return new ConfigDef.Validator() {
            @Override
            public void ensureValid(String name, Object value) {
                if (!predicate.test(value)) {
                    throw new ConfigException(name, value, "must " + description);
                }
            }

            @Override
            public String toString() {
                return description;
            }
        };
    }
}
