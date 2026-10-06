package io.automq.connect.utils.recommenders;

import java.util.Collections;
import java.util.List;
import java.util.Map;

@FunctionalInterface
public interface ValidValuesCallback {
    public static final ValidValuesCallback EMPTY =
            (configItem, settings) -> Collections.emptyList();

    public List<Object> validValues(String var1, Map<String, Object> var2);
}
