package io.automq.connect.formatter.json;

import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

public class JsonFormatterConfig extends AbstractConfig {
    private static final String SCHEMA_CACHE_SIZE = "schemas.cache.size";
    private static final String SCHEMAS_ENABLED = "schemas.enable";

    public JsonFormatterConfig(Map<?, ?> originals) {
        super(config(), originals);
    }

    public static ConfigDef config() {
        ConfigDef definition = new ConfigDef();
        definition.define(SCHEMA_CACHE_SIZE, ConfigDef.Type.INT, 128, ConfigDef.Range.between(0, 2048),
            ConfigDef.Importance.MEDIUM, "Maximum number of schemas cached by the JSON formatter.");
        definition.define(SCHEMAS_ENABLED, ConfigDef.Type.BOOLEAN, false,
            ConfigDef.Importance.MEDIUM, "Include schemas in serialized keys and values.");
        return definition;
    }
}
