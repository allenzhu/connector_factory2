package io.automq.connect.formatter.string;

import io.automq.connect.formatter.api.FormatterConfig;
import io.automq.connect.utils.ConfigKeys;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public class StringFormatterConfig extends FormatterConfig {
    private static final ConfigDef CONFIG_DEF = StringFormatterConfig.configKeys().toConfigDef();

    public static ConfigDef config() {
        return CONFIG_DEF;
    }

    public static ConfigKeys configKeys() {
        ConfigKeys keys = new ConfigKeys();
        return keys;
    }

    public StringFormatterConfig(Map<?, ?> originals) {
        super(StringFormatterConfig.config(), originals);
    }
}
