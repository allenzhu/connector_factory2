package io.automq.connect.http.config;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public enum HttpOffsetMode {
    SIMPLE_INCREMENTING,
    CHAINING,
    CURSOR_PAGINATION;

    static List<String> getValidModes() {
        return Arrays.stream(HttpOffsetMode.values()).map(Enum::name).collect(Collectors.toList());
    }
}
