package io.automq.connect.jdbc.util;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.automq.connect.jdbc.dialect.DatabaseDialects;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public class DatabaseDialectRecommender implements ConfigDef.Recommender, ConfigDef.Validator {

    public static final DatabaseDialectRecommender INSTANCE = new DatabaseDialectRecommender();

    private static final List<Object> DIALECT_NAMES;

    static {
        DIALECT_NAMES = new ArrayList<>();
        DIALECT_NAMES.add("");
        DIALECT_NAMES.addAll(DatabaseDialects.registeredDialectNames());
    }

    public List<Object> validValues(String var1, Map<String, Object> var2) {
        return DIALECT_NAMES;
    }

    public boolean visible(String var1, Map<String, Object> var2) {
        return true;
    }

    @Override
    public void ensureValid(String key, Object value) {
        if (value != null && !DIALECT_NAMES.contains(value.toString())) {
            throw new ConfigException(key, value, "Invalid enumerator");
        }
    }

    @Override
    public String toString() {
        return DIALECT_NAMES.toString();
    }
}
