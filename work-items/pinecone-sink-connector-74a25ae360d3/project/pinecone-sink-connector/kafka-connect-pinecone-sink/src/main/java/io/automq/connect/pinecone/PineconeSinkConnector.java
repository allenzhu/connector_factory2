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
    private static Logger log = LoggerFactory.getLogger(PineconeSinkConnector.class);
    PineconeSinkConnectorConfig config;

    public void start(Map<String, String> settings) {
        log.info("Starting PineconeSinkConnector.");
        this.config = new PineconeSinkConnectorConfig(settings);
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        ArrayList<Map<String, String>> configs = new ArrayList<Map<String, String>>();
        Map<String, String> taskConfig = new HashMap<>(this.config.originalsStrings());
        for (int i = 0; i < maxTasks; ++i) {
            configs.add(taskConfig);
        }
        return configs;
    }

    public void stop() {
        log.info("Stopping PineconeSinkConnector.");
    }

    public ConfigDef config() {
        return PineconeSinkConnectorConfig.config();
    }

    public Class<? extends Task> taskClass() {
        return PineconeSinkTask.class;
    }

    public String version() {
        return Version.forClass(((Object)((Object)this)).getClass());
    }
}

