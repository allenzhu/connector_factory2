package io.automq.connect.storage.common;

import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;

public class ParentValueRecommender extends GenericRecommender {
    protected String parentConfigName;
    protected Object parentConfigValue;

    public ParentValueRecommender(
            String parentConfigName, Object parentConfigValue, Object[] validValues) {
        this(parentConfigName, parentConfigValue, Arrays.asList(validValues));
    }

    public ParentValueRecommender(
            String parentConfigName, Object parentConfigValue, Collection<Object> validValues) {
        Objects.requireNonNull(parentConfigName, "parentConfigName cannot be null.");
        this.parentConfigName = parentConfigName;
        this.parentConfigValue = parentConfigValue;
        this.addValidValues(validValues);
    }

    @Override
    public boolean visible(String name, Map<String, Object> connectorConfigs) {
        return Objects.equals(connectorConfigs.get(this.parentConfigName), this.parentConfigValue);
    }
}
