package io.automq.connect.utils;

import org.apache.kafka.common.config.ConfigDef;

import java.util.LinkedHashMap;
import java.util.Map;

public final class ConfigKeys {
    private final Map<String, Key> keys = new LinkedHashMap<>();

    public Key define(String name) {
        return keys.computeIfAbsent(name, Key::new);
    }

    public ConfigDef addKeysTo(ConfigDef definition, Map<String, Key> duplicates) {
        for (Key key : keys.values()) {
            if (definition.names().contains(key.name)) {
                if (duplicates != null) {
                    duplicates.put(key.name, key);
                }
            } else {
                definition.define(
                    key.name,
                    key.type,
                    key.value,
                    key.validator,
                    key.importance,
                    key.documentation,
                    key.group,
                    key.order,
                    key.width,
                    key.displayName);
            }
        }
        return definition;
    }

    public static final class Key {
        private final String name;
        private ConfigDef.Type type = ConfigDef.Type.STRING;
        private Object value = ConfigDef.NO_DEFAULT_VALUE;
        private ConfigDef.Validator validator;
        private ConfigDef.Importance importance = ConfigDef.Importance.HIGH;
        private String documentation = "";
        private String group = "";
        private int order = -1;
        private ConfigDef.Width width = ConfigDef.Width.NONE;
        private String displayName;

        private Key(String name) {
            this.name = name;
            displayName = name;
        }

        public Key type(ConfigDef.Type type) {
            this.type = type;
            return this;
        }

        public Key defaultValue(Object value) {
            this.value = value;
            return this;
        }

        public Key validator(ConfigDef.Validator validator) {
            this.validator = validator;
            return this;
        }

        public Key importance(ConfigDef.Importance importance) {
            this.importance = importance;
            return this;
        }

        public Key documentation(String documentation) {
            this.documentation = documentation;
            return this;
        }

        public Key group(String group) {
            this.group = group;
            return this;
        }

        public Key orderInGroup(int order) {
            this.order = order;
            return this;
        }

        public Key width(ConfigDef.Width width) {
            this.width = width;
            return this;
        }

        public Key displayName(String displayName) {
            this.displayName = displayName;
            return this;
        }
    }
}
