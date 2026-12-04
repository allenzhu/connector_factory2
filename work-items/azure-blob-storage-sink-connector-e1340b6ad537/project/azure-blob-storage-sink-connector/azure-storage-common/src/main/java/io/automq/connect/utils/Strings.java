package io.automq.connect.utils;

import java.util.Locale;

public final class Strings {
    private Strings() {
    }

    public static String toLowerCase(String value) {
        return value == null ? null : value.toLowerCase(Locale.getDefault());
    }

    public static String toUpperCase(String value) {
        return value == null ? null : value.toUpperCase(Locale.getDefault());
    }

    public static boolean isNotBlank(String value) {
        return value != null && !value.trim().isEmpty();
    }
}
