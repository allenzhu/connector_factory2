package io.automq.connect.utils;

import java.util.Collection;
import java.util.Locale;
import java.util.stream.Collectors;

public final class Strings {
    private Strings() {
    }

    public static String toLowerCase(String value) {
        return value == null ? null : value.toLowerCase(Locale.ROOT);
    }

    public static String toUpperCase(String value) {
        return value == null ? null : value.toUpperCase(Locale.ROOT);
    }

    public static boolean isNullOrEmpty(String value) {
        return value == null || value.isEmpty();
    }

    public static boolean isNullOrBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    public static boolean isNotBlank(String value) {
        return !isNullOrBlank(value);
    }

    public static String readableJoin(CharSequence delimiter, Collection<?> values) {
        return "either "
                + values.stream().map(String::valueOf).collect(Collectors.joining(delimiter));
    }
}
