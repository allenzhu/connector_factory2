package io.automq.connect.utils;

public final class Strings {
    private Strings() {
    }

    public static boolean isNullOrBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
