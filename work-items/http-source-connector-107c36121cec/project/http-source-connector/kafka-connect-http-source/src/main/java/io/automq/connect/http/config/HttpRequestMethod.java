package io.automq.connect.http.config;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public enum HttpRequestMethod {
    GET,
    POST;

    static List<String> getValidMethods() {
        return Arrays.stream(HttpRequestMethod.values())
                .map(Enum::name)
                .collect(Collectors.toList());
    }
}
