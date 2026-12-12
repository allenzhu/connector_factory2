package io.automq.connect.databricks.deltalake;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

public class DatabricksDeltaLakeSinkConnector extends SinkConnector {
    Map<String, String> properties;

    @Override
    public void start(Map<String, String> settings) {
        this.properties = settings;
        new DatabricksDeltaLakeSinkConnectorConfig(settings);
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        ArrayList<Map<String, String>> taskConfigs = new ArrayList<Map<String, String>>(maxTasks);
        for (int i = 0; i < maxTasks; ++i) {
            taskConfigs.add(this.properties);
        }
        return taskConfigs;
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return DatabricksDeltaLakeSinkConnectorConfig.config();
    }

    @Override
    public Class<? extends Task> taskClass() {
        return DatabricksDeltaLakeSinkTask.class;
    }

    @Override
    public String version() {
        return getVersion();
    }

    static String getVersion() {
        String version =
                DatabricksDeltaLakeSinkConnector.class.getPackage().getImplementationVersion();
        return version == null ? "1.1.0" : version;
    }
}
