package io.automq.connect.utils.recommenders;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;

public final class Recommenders {
    private Recommenders() {
    }

    public static ConfigDef.Recommender enumValues(Class<? extends Enum<?>> type) {
        List<Object> values = Arrays.stream(type.getEnumConstants())
            .map(value -> (Object) value.toString().toLowerCase(Locale.ROOT))
            .toList();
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
