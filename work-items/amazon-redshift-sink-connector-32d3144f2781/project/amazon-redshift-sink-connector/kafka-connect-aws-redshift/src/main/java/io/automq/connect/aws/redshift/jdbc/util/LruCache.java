package io.automq.connect.aws.redshift.jdbc.util;

import java.util.LinkedHashMap;
import java.util.Map.Entry;

public class LruCache<K, V> extends LinkedHashMap<K, V> {
    private final int maxEntries;

    public LruCache(int maxEntries) {
        super(16, 0.75F, true);
        this.maxEntries = maxEntries;
    }

    @Override
    protected boolean removeEldestEntry(Entry<K, V> entry) {
        return this.size() > this.maxEntries;
    }
}
