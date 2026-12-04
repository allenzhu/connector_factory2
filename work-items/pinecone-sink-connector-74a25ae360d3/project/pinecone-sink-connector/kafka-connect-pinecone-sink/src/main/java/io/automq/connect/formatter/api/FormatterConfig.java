package io.automq.connect.formatter.api;

import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

public abstract class FormatterConfig extends AbstractConfig {
    protected FormatterConfig(ConfigDef configDef, Map<?, ?> originals) {
        super(configDef, originals);
    }
}

