package io.automq.connect.gcs;

import io.automq.connect.gcs.util.Version;
import io.confluent.connect.storage.partitioner.FieldPartitionerValidator;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GcsSinkConnector extends SinkConnector {
    private static final Logger log = LoggerFactory.getLogger(GcsSinkConnector.class);
    private Map<String, String> configProps;
    private GcsSinkConnectorConfig config;

    public GcsSinkConnector() {
    }

    public String version() {
        return Version.getVersion();
    }

    public void start(Map<String, String> props) {
        this.configProps = new HashMap<String, String>(props);
        this.config = new GcsSinkConnectorConfig(props);
        log.info("Starting GCS connector {}", (Object)this.config.getName());
    }

    public Class<? extends Task> taskClass() {
        return GcsSinkTask.class;
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        HashMap<String, String> taskProps = new HashMap<String, String>(this.configProps);
        ArrayList<Map<String, String>> taskConfigs = new ArrayList<Map<String, String>>(maxTasks);
        for (int i = 0; i < maxTasks; ++i) {
            taskConfigs.add(taskProps);
        }
        return taskConfigs;
    }

    public void stop() {
        log.info("Shutting down GCS connector {}", (Object)this.config.getName());
    }

    public ConfigDef config() {
        return GcsSinkConnectorConfig.getConfig();
    }

    public Config validate(Map<String, String> connectorConfigs) {
        Config config = super.validate(connectorConfigs);
        return new FieldPartitionerValidator(connectorConfigs, config).validate();
    }
}
