package io.automq.connect.jms;

import io.automq.connect.jms.core.source.BaseJmsSourceConnector;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;

import java.util.Map;

public class JmsSourceConnector extends BaseJmsSourceConnector<JmsSourceConnectorConfig> {
    public String version() {
        return Version.getVersion();
    }

    public Class<? extends Task> taskClass() {
        return JmsSourceTask.class;
    }

    public ConfigDef config() {
        return JmsSourceConnectorConfig.newConfigDef();
    }

    protected JmsSourceConnectorConfig config(Map<String, String> settings) {
        return new JmsSourceConnectorConfig(settings);
    }
}
