package io.automq.connect.utils.recommenders;

import java.util.Map;

@FunctionalInterface
public interface VisibleCallback {
    VisibleCallback ALWAYS_VISIBLE = (name, parsedConfig) -> true;

    boolean visible(String name, Map<String, Object> parsedConfig);
}
