package io.automq.connect.storage.common;

import org.apache.kafka.common.config.ConfigDef;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;

public class GenericRecommender implements ConfigDef.Recommender {
    // We need a set to avoid duplicates
    private final Set<Object> validValues = new CopyOnWriteArraySet<>();

    public void addValidValues(Collection<Object> values) {
        validValues.addAll(values);
    }

    @Override
    public List<Object> validValues(String name, Map<String, Object> connectorConfigs) {
        return new ArrayList<>(validValues);
    }

    @Override
    public boolean visible(String name, Map<String, Object> connectorConfigs) {
        return true;
    }
}
