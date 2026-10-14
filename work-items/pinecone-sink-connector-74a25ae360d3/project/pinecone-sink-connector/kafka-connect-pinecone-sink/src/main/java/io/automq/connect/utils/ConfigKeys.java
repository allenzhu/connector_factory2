package io.automq.connect.utils;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;

public class ConfigKeys {
    private final Map<String, Key> keys = new LinkedHashMap<>();

    public Key define(String name, ConfigDef.Type type) {
        Key key = keys.computeIfAbsent(name, Key::new);
        key.type = type;
        return key;
    }

    public ConfigDef toConfigDef() {
        ConfigDef result = new ConfigDef();
        Map<String, Integer> order = new LinkedHashMap<>();
        for (Key key : keys.values()) {
            result.define(key.name, key.type, key.defaultValue, key.validator, key.importance, key.documentation,
            key.group, order.merge(key.group, 1, Integer::sum), key.width, key.displayName);
        }
        return result;
    }

    public static class Key {
        private final String name;
        private ConfigDef.Type type = ConfigDef.Type.STRING;
        private Object defaultValue = ConfigDef.NO_DEFAULT_VALUE;
        private ConfigDef.Validator validator;
        private ConfigDef.Importance importance = ConfigDef.Importance.HIGH;
        private ConfigDef.Width width = ConfigDef.Width.NONE;
        private String documentation = "";
        private String group;
        private String displayName;

        private Key(String name) {
            this.name = name;
        }

        public Key defaultValue(Object value) {
            defaultValue = value;
            return this;
        }

        public Key validator(ConfigDef.Validator value) {
            validator = value;
            return this;
        }

        public Key importance(ConfigDef.Importance value) {
            importance = value;
            return this;
        }

        public Key width(ConfigDef.Width value) {
            width = value;
            return this;
        }

        public Key documentation(String value) {
            documentation = value;
            return this;
        }

        public Key group(String value) {
            group = value;
            return this;
        }

        public Key displayName(String value) {
            displayName = value;
            return this;
        }
    }
}
