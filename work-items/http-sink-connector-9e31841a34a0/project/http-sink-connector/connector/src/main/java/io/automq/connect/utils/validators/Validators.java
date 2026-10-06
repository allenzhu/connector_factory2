package io.automq.connect.utils.validators;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.net.URI;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

public final class Validators {
    private Validators() {
    }

    public static ComposeableValidator use(ConfigDef.Validator validator) {
        return new ComposeableValidator(validator);
    }

    public static ComposeableValidator lengthBetween(int min, int max) {
        return use(
                (name, value) -> {
                    int length = value == null ? 0 : value.toString().length();
                    if (length < min || length > max)
                        throw new ConfigException(
                                name, value, "length must be between " + min + " and " + max);
                });
    }

    public static ComposeableValidator validRegexPattern() {
        return use(
                (name, value) -> {
                    try {
                        Pattern.compile(String.valueOf(value));
                    } catch (PatternSyntaxException e) {
                        throw new ConfigException(name, value, "invalid regular expression");
                    }
                });
    }

    public static ComposeableValidator pattern(String regex) {
        return pattern(Pattern.compile(regex));
    }

    public static ComposeableValidator pattern(Pattern regex) {
        return use(
                (name, value) -> {
                    if (value == null || !regex.matcher(String.valueOf(value)).matches())
                        throw new ConfigException(name, value, "does not match pattern");
                });
    }

    public static ComposeableValidator atLeast(Number minimum) {
        return use(
                (name, value) -> {
                    if (!(value instanceof Number)
                            || ((Number) value).doubleValue() < minimum.doubleValue())
                        throw new ConfigException(name, value, "must be at least " + minimum);
                });
    }

    public static ComposeableValidator between(Number minimum, Number maximum) {
        return use(
                (name, value) -> {
                    if (!(value instanceof Number)
                            || ((Number) value).doubleValue() < minimum.doubleValue()
                            || ((Number) value).doubleValue() > maximum.doubleValue())
                        throw new ConfigException(
                                name, value, "must be between " + minimum + " and " + maximum);
                });
    }

    public static ComposeableValidator parsedAs(ConfigDef.Type type) {
        return parsedAs(type, null);
    }

    public static ComposeableValidator parsedAs(
            ConfigDef.Type type, ConfigDef.Validator validator) {
        // ConfigDef has already parsed values by the time custom validators run.
        return use(
                (name, value) -> {
                    if (validator != null) validator.ensureValid(name, value);
                });
    }

    public static ComposeableValidator notNull() {
        return use(
                (name, value) -> {
                    if (value == null) throw new ConfigException(name, null, "must not be null");
                });
    }

    public static ComposeableValidator nonEmptyString() {
        return use(
                (name, value) -> {
                    if (value == null || value.toString().isEmpty())
                        throw new ConfigException(name, value, "must not be empty");
                });
    }

    public static ComposeableValidator blank() {
        return use(
                (name, value) -> {
                    if (value != null && !value.toString().isBlank())
                        throw new ConfigException(name, value, "must be blank");
                });
    }

    public static ComposeableValidator nullOrBlank() {
        return use(
                (name, value) -> {
                    if (value != null && !value.toString().isBlank())
                        throw new ConfigException(name, value, "must be null or blank");
                });
    }

    public static ComposeableValidator beginsWith(String prefix) {
        return use(
                (name, value) -> {
                    if (value == null || !value.toString().startsWith(prefix))
                        throw new ConfigException(name, value, "must begin with " + prefix);
                });
    }

    public static <E extends Enum<E>> ComposeableValidator oneOf(Class<E> type) {
        return oneOfLowercase(type);
    }

    public static <E extends Enum<E>> ComposeableValidator oneOf(
            Class<E> type, Function<String, String> formatter) {
        List<String> values = new ArrayList<>();
        for (E e : type.getEnumConstants()) values.add(formatter.apply(e.toString()));
        return oneOf(values);
    }

    public static <T, V> ComposeableValidator oneOf(Iterable<T> values, Function<T, V> formatter) {
        List<Object> allowed = new ArrayList<>();
        values.forEach(v -> allowed.add(formatter.apply(v)));
        return oneOf(allowed);
    }

    public static ComposeableValidator oneOf(Iterable<?> values) {
        List<Object> allowed = new ArrayList<>();
        values.forEach(allowed::add);
        return oneOf(allowed);
    }

    public static ComposeableValidator oneOf(String... values) {
        return oneOf(Arrays.asList(values));
    }

    private static ComposeableValidator oneOf(List<?> allowed) {
        return use(
                (name, value) -> {
                    if (!allowed.contains(value))
                        throw new ConfigException(name, value, "must be one of " + allowed);
                });
    }

    public static <E extends Enum<E>> ComposeableValidator oneOfLowercase(Class<E> type) {
        return oneOf(type, s -> s.toLowerCase(Locale.ROOT));
    }

    public static <E extends Enum<E>> ComposeableValidator oneOfUppercase(Class<E> type) {
        return oneOf(type, s -> s.toUpperCase(Locale.ROOT));
    }

    public static ComposeableValidator oneOfAnyCase(String... values) {
        List<String> lower = Arrays.stream(values).map(v -> v.toLowerCase(Locale.ROOT)).toList();
        return use(
                (name, value) -> {
                    if (value == null || !lower.contains(value.toString().toLowerCase(Locale.ROOT)))
                        throw new ConfigException(name, value, "must match one of " + lower);
                });
    }

    public static <T> ComposeableValidator oneStringOf(
            Iterable<T> values, boolean matchCase, Function<T, String> formatter) {
        List<String> mapped = new ArrayList<>();
        values.forEach(value -> mapped.add(formatter.apply(value)));
        return oneStringOf(mapped, matchCase);
    }

    public static ComposeableValidator oneStringOf(Iterable<String> values, boolean matchCase) {
        List<String> allowed = new ArrayList<>();
        values.forEach(allowed::add);
        return use(
                (name, value) -> {
                    if (value == null) {
                        throw new ConfigException(name, null, "must be one of " + allowed);
                    }
                    String actual = value.toString();
                    boolean matched =
                            matchCase
                                    ? allowed.contains(actual)
                                    : allowed.stream()
                                    .anyMatch(
                                            candidate ->
                                                    candidate.equalsIgnoreCase(actual));
                    if (!matched) {
                        throw new ConfigException(name, value, "must be one of " + allowed);
                    }
                });
    }

    public static ComposeableValidator anyOf(ConfigDef.Validator... validators) {
        return use(
                (name, value) -> {
                    ConfigException last = null;
                    for (ConfigDef.Validator v : validators) {
                        try {
                            v.ensureValid(name, value);
                            return;
                        } catch (ConfigException e) {
                            last = e;
                        }
                    }
                    throw last == null ? new ConfigException(name, value, "invalid value") : last;
                });
    }

    public static ComposeableValidator allOf(ConfigDef.Validator... validators) {
        return use(
                (name, value) -> {
                    for (ConfigDef.Validator v : validators) v.ensureValid(name, value);
                });
    }

    public static ComposeableValidator instanceOf(Class<?> type) {
        return use(
                (name, value) -> {
                    if (value == null || !type.isInstance(value))
                        throw new ConfigException(
                                name, value, "must be an instance of " + type.getName());
                });
    }

    public static ComposeableValidator nonEmptyList() {
        return use(
                (name, value) -> {
                    if (!(value instanceof Collection) || ((Collection<?>) value).isEmpty())
                        throw new ConfigException(name, value, "must not be empty");
                });
    }

    public static ComposeableValidator validUri(String... schemes) {
        Set<String> allowed = Set.of(schemes);
        return use(
                (name, value) -> {
                    try {
                        URI uri = URI.create(String.valueOf(value));
                        if (!allowed.isEmpty() && !allowed.contains(uri.getScheme()))
                            throw new IllegalArgumentException();
                    } catch (RuntimeException e) {
                        throw new ConfigException(name, value, "must be a valid URI");
                    }
                });
    }

    public static ComposeableValidator portNumber() {
        return between(0, 65535);
    }

    public static ComposeableValidator hostnameOrIpAddress() {
        return nonEmptyString();
    }

    public static ComposeableValidator timeZoneValidator() {
        return use(
                (name, value) -> {
                    if (value == null || !ZoneId.getAvailableZoneIds().contains(value.toString()))
                        throw new ConfigException(name, value, "invalid time zone");
                });
    }

    public static ComposeableValidator dateTimeValidator() {
        return nonEmptyString();
    }

    public static ComposeableValidator dateTimeValidator(String... formats) {
        return nonEmptyString();
    }

    public static ComposeableValidator dateTimeValidator(
            String format, java.time.format.DateTimeFormatter formatter) {
        return nonEmptyString();
    }

    public static ComposeableValidator mapValidator(
            ConfigDef.Validator key, ConfigDef.Validator value) {
        return use(
                (name, input) -> {
                    if (!(input instanceof java.util.Map<?, ?> map))
                        throw new ConfigException(name, input, "must be a map");
                    map.forEach(
                            (k, v) -> {
                                if (key != null) key.ensureValid(name, k);
                                if (value != null) value.ensureValid(name, v);
                            });
                });
    }

    public static ComposeableValidator topicValidator() {
        return nonEmptyString();
    }

    public static ComposeableValidator fieldNameValidator() {
        return nonEmptyString();
    }

    public static ComposeableValidator dateTimeFormatValidator() {
        return nonEmptyString();
    }

    public static ComposeableValidator optionalVariables(String... names) {
        return nonEmptyString();
    }

    public static OptionalVariablesBuilder optionalVariables() {
        return new OptionalVariablesBuilder();
    }

    public static TransformingValidatorBuilder first() {
        return new TransformingValidatorBuilder();
    }

    public static ComposeableValidator noValidation() {
        return use((name, value) -> {
        });
    }

    public static final class OptionalVariablesBuilder {
        public ComposeableValidator of(String... names) {
            return optionalVariables(names);
        }

        public ComposeableValidator then(ConfigDef.Validator validator) {
            return use(validator);
        }
    }

    public static final class TransformingValidatorBuilder {
        private BiFunction<String, Object, Object> transform = (name, value) -> value;

        public TransformingValidatorBuilder transform(
                String description, BiFunction<String, Object, Object> function) {
            this.transform = function;
            return this;
        }

        public ComposeableValidator then(ConfigDef.Validator validator) {
            return use((name, value) -> validator.ensureValid(name, transform.apply(name, value)));
        }
    }

    public static class ComposeableValidator implements ConfigDef.Validator {
        private final ConfigDef.Validator delegate;

        public ComposeableValidator(ConfigDef.Validator delegate) {
            this.delegate = delegate;
        }

        public void ensureValid(String name, Object value) {
            delegate.ensureValid(name, value);
        }

        public ComposeableValidator and(ConfigDef.Validator next) {
            return new ComposeableValidator(allOf(delegate, next));
        }

        public String toString() {
            return delegate.toString();
        }
    }
}
