package io.automq.connect.utils.recommenders;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.config.ConfigDef;

public final class Recommenders {
    private Recommenders() {}

    @SafeVarargs
    public static <E extends Enum<E>> ConfigDef.Recommender enumValues(
            Class<E> enumClass, E... excluded) {
        Set<String> choices = new LinkedHashSet<>();
        for (E value : enumClass.getEnumConstants()) {
            choices.add(value.toString().toLowerCase(Locale.getDefault()));
        }
        for (E value : excluded) {
            choices.remove(value.toString().toLowerCase(Locale.getDefault()));
        }
        List<Object> recommendations = List.copyOf(new HashSet<>(choices));
        return new ConfigDef.Recommender() {
            @Override
            public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
                return recommendations;
            }

            @Override
            public boolean visible(String name, Map<String, Object> parsedConfig) {
                return true;
            }

            @Override
            public String toString() {
                return recommendations.toString();
            }
        };
    }
}
