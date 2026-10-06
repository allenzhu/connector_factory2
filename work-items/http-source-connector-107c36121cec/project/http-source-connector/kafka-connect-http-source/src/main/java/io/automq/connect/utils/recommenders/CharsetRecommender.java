package io.automq.connect.utils.recommenders;

import io.automq.connect.utils.collect.ImmutableList;

import org.apache.kafka.common.config.ConfigDef;

import java.util.List;
import java.util.Map;

class CharsetRecommender implements ConfigDef.Recommender {
    private final List<Object> charsets;
    private final VisibleCallback visible;

    CharsetRecommender(Iterable<String> charsets, VisibleCallback visible) {
        this.visible = visible;
        this.charsets = ImmutableList.copyOf(charsets);
    }

    public List<Object> validValues(String s, Map<String, Object> map) {
        return this.charsets;
    }

    public boolean visible(String s, Map<String, Object> map) {
        return this.visible.visible(s, map);
    }
}
