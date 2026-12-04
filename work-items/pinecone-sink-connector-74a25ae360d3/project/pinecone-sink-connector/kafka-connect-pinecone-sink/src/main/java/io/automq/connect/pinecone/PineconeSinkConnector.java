package io.automq.connect.pinecone;

import io.automq.connect.utils.Version;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PineconeSinkConnector extends SinkConnector {
    private static final Logger log = LoggerFactory.getLogger(PineconeSinkConnector.class);
    private PineconeSinkConnectorConfig config;

    @Override
    public void start(Map<String, String> settings) {
        log.info("Starting PineconeSinkConnector.");
        config = new PineconeSinkConnectorConfig(settings);
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> configs = new ArrayList<>();
        Map<String, String> taskConfig = new HashMap<>(config.originalsStrings());
        for (int task = 0; task < maxTasks; task++) {
            configs.add(taskConfig);
        }
        return configs;
    }

    @Override
    public void stop() {
        log.info("Stopping PineconeSinkConnector.");
    }

    @Override
    public ConfigDef config() {
        return PineconeSinkConnectorConfig.config();
    }

    @Override
    public Class<? extends Task> taskClass() {
        return PineconeSinkTask.class;
    }

    @Override
    public String version() {
        return Version.forClass(getClass());
    }
}
