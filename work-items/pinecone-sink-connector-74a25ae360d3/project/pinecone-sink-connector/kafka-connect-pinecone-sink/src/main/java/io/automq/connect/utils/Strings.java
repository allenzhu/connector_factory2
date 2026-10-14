package io.automq.connect.utils;

import java.util.Locale;

public class Strings {
    public static boolean isNullOrBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    public static String toLowerCase(String value) {
        return value == null ? null : value.toLowerCase(Locale.getDefault());
    }
}
