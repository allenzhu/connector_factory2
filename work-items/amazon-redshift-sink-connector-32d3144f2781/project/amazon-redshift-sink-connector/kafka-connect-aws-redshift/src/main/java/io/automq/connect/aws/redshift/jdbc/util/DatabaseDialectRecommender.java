package io.automq.connect.aws.redshift.jdbc.util;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialects;

import org.apache.kafka.common.config.ConfigDef.Recommender;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class DatabaseDialectRecommender implements Recommender, Validator {
    public static final DatabaseDialectRecommender INSTANCE = new DatabaseDialectRecommender();
    private static final List<Object> DIALECT_NAMES = new ArrayList<>();

    public List<Object> validValues(String name, Map<String, Object> settings) {
        return DIALECT_NAMES;
    }

    public boolean visible(String name, Map<String, Object> settings) {
        return true;
    }

    public void ensureValid(String key, Object value) {
        if (value != null && !DIALECT_NAMES.contains(value.toString())) {
            throw new ConfigException(key, value, "Invalid enumerator");
        }
    }

    @Override
    public String toString() {
        return DIALECT_NAMES.toString();
    }

    static {
        DIALECT_NAMES.add("");
        DIALECT_NAMES.addAll(DatabaseDialects.registeredDialectNames());
    }
}
