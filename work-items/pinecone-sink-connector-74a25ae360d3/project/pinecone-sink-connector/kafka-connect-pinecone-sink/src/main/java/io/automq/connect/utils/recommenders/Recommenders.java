package io.automq.connect.utils.recommenders;

import io.automq.connect.utils.Strings;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.config.ConfigDef;

public class Recommenders {
    @SafeVarargs
    public static <T extends Enum<T>> ConfigDef.Recommender enumValues(Class<T> enumClass, T... excludes) {
        Set<String> values = new LinkedHashSet<>();
        for (T value : enumClass.getEnumConstants()) {
            values.add(Strings.toLowerCase(value.toString()));
        }
        for (T value : excludes) {
            values.remove(Strings.toLowerCase(value.toString()));
        }
        return new ConfigDef.Recommender() {
            public List<Object> validValues(String name, Map<String, Object> connectorConfigs) {
                return new ArrayList<>(values);
            }

            public boolean visible(String name, Map<String, Object> connectorConfigs) {
                return true;
            }
        };
    }
}
