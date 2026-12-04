package io.automq.connect.http.writer;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public enum SignatureAlgorithm {
    RS256;

    public static List<String> getValidValues() {
        return Arrays.stream(SignatureAlgorithm.values())
                .map(Enum::name)
                .collect(Collectors.toList());
    }
}
