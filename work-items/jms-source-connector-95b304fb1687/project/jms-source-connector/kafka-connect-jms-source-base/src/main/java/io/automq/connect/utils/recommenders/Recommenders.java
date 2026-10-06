package io.automq.connect.utils.recommenders;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public final class Recommenders {
    private Recommenders() {
    }

    public static ConfigDef.Recommender anyOf(Object... allowedValues) {
        List<Object> values = List.copyOf(Arrays.asList(allowedValues));
        return new ConfigDef.Recommender() {
            @Override
            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return values;
            }

            @Override
            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return true;
            }
        };
    }
}
