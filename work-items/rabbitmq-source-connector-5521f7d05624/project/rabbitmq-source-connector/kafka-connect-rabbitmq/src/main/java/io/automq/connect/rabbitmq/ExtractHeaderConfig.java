package io.automq.connect.rabbitmq;

import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

/** Configuration for the RabbitMQ header extraction SMTs. */
public class ExtractHeaderConfig extends AbstractConfig {
    public static final String HEADER_NAME_CONF = "header.name";

    public final String headerName = getString(HEADER_NAME_CONF);

    public ExtractHeaderConfig(Map<?, ?> originals) {
        super(config(), originals);
    }

    public static ConfigDef config() {
        return new ConfigDef().define(
            HEADER_NAME_CONF,
            ConfigDef.Type.STRING,
            ConfigDef.Importance.HIGH,
            "Header name.");
    }
}
