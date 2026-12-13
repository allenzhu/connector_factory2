package io.automq.connect.storage.common.util;

public class StringUtils {
    public static boolean isBlank(String string) {
        return string == null || string.isEmpty() || string.trim().isEmpty();
    }

    public static boolean isNotBlank(String string) {
        return !StringUtils.isBlank(string);
    }
}
