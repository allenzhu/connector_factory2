package io.automq.connect.formatter.json;

import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

final class JsonFormatterConfig extends AbstractConfig {
    private static final String GROUP_NAME = "JSON Formatter";
    private static final ConfigDef CONFIG =
            new ConfigDef()
                    .define(
                            "schemas.cache.size",
                            ConfigDef.Type.INT,
                            128,
                            ConfigDef.Range.between(0, 2048),
                            ConfigDef.Importance.MEDIUM,
                            "The maximum number of schemas that can be cached in the JSON formatter.",
                            GROUP_NAME,
                            0,
                            ConfigDef.Width.MEDIUM,
                            "Cache Size")
                    .define(
                            "schemas.enable",
                            ConfigDef.Type.BOOLEAN,
                            false,
                            ConfigDef.Importance.MEDIUM,
                            "Include schemas within each of the serialized values and keys.",
                            GROUP_NAME,
                            1,
                            ConfigDef.Width.MEDIUM,
                            "Schemas Enabled");

    JsonFormatterConfig(Map<String, ?> properties) {
        super(CONFIG, properties);
    }
}
