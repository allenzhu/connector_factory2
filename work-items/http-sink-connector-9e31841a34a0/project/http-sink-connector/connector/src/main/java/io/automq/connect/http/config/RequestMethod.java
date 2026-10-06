package io.automq.connect.http.config;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public enum RequestMethod {
    PUT,
    POST,
    PATCH;

    static List<String> getValidMethods() {
        return Arrays.stream(RequestMethod.values()).map(Enum::name).collect(Collectors.toList());
    }
}
