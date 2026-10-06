package io.automq.connect.formatter.api;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public abstract class FormatterConfig extends AbstractConfig {
    protected FormatterConfig(ConfigDef configDef, Map<?, ?> originals) {
        super(configDef, originals);
    }
}
