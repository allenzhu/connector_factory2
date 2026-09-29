package io.automq.connect.utils.collect;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public final class ImmutableMap {
    private ImmutableMap() {
    }

    public static <K, V> Map<K, V> of(K key1, V value1, K key2, V value2) {
        LinkedHashMap<K, V> result = new LinkedHashMap<>();
        result.put(key1, value1);
        result.put(key2, value2);
        return Collections.unmodifiableMap(result);
    }

    public static <K, V> Map<K, V> of(K key1, V value1, K key2, V value2, K key3, V value3) {
        LinkedHashMap<K, V> result = new LinkedHashMap<>();
        result.put(key1, value1);
        result.put(key2, value2);
        result.put(key3, value3);
        return Collections.unmodifiableMap(result);
    }

    public static <K, V> Map<K, V> of(
            K key1, V value1, K key2, V value2, K key3, V value3, K key4, V value4) {
        LinkedHashMap<K, V> result = new LinkedHashMap<>();
        result.put(key1, value1);
        result.put(key2, value2);
        result.put(key3, value3);
        result.put(key4, value4);
        return Collections.unmodifiableMap(result);
    }
}
