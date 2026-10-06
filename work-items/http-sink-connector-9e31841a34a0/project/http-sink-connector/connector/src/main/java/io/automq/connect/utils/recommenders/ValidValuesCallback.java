package io.automq.connect.utils.recommenders;

import java.util.Collections;
import java.util.List;
import java.util.Map;

@FunctionalInterface
public interface ValidValuesCallback {
    ValidValuesCallback EMPTY = (name, values) -> Collections.emptyList();

    List<Object> validValues(String name, Map<String, Object> values);
}
