package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.common.config.ConfigDef.Recommender;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigException;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class EnumRecommender implements Validator, Recommender {
    private final List<String> canonicalValues;
    private final Set<String> validValues;

    private EnumRecommender(List<String> canonicalValues, Set<String> validValues) {
        this.canonicalValues = canonicalValues;
        this.validValues = validValues;
    }

    @SafeVarargs
    public static <E> EnumRecommender in(E... enumerators) {
        List<String> canonicalValues = new ArrayList<>(enumerators.length);
        Set<String> validValues = new HashSet<>(enumerators.length * 2);

        for (E e : enumerators) {
            canonicalValues.add(e.toString().toLowerCase());
            validValues.add(e.toString().toUpperCase(Locale.ROOT));
            validValues.add(e.toString().toLowerCase(Locale.ROOT));
        }

        return new EnumRecommender(canonicalValues, validValues);
    }

    public void ensureValid(String key, Object value) {
        if (value instanceof List) {
            for (Object v : (List) value) {
                if (v == null) {
                    this.validate(key, null);
                } else {
                    this.validate(key, v);
                }
            }
        } else {
            this.validate(key, value);
        }
    }

    protected void validate(String key, Object value) {
        if (value != null && !this.validValues.contains(value.toString())) {
            throw new ConfigException(key, value, "Invalid enumerator");
        }
    }

    @Override
    public String toString() {
        return this.canonicalValues.toString();
    }

    public List<Object> validValues(String name, Map<String, Object> connectorConfigs) {
        return new ArrayList<>(this.canonicalValues);
    }

    public boolean visible(String name, Map<String, Object> connectorConfigs) {
        return true;
    }
}
