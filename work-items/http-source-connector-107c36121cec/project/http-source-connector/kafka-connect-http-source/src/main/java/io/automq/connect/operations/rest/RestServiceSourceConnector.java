package io.automq.connect.operations.rest;

import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.util.ConnectorUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public abstract class RestServiceSourceConnector<ConfigT extends RestServiceSourceConnectorConfig>
        extends SourceConnector {
    private static final Logger log = LoggerFactory.getLogger(RestServiceSourceConnector.class);
    private ConfigT config;

    public void start(Map<String, String> map) {
        this.config = this.createConfig(map);
    }

    protected ConfigT connectorConfig() {
        return this.config;
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<String> allEntityNames = this.connectorConfig().entityNames();
        return ConnectorUtils.groupPartitions(allEntityNames, maxTasks).stream()
                .map(this::taskConfigsFor)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    public void stop() {}

    protected Map<String, String> taskConfigsFor(List<String> entityNames) {
        if (entityNames == null || entityNames.isEmpty()) {
            return null;
        }
        List<String> existing = this.connectorConfig().entityNames();
        Map<String, String> taskConfig = this.connectorConfig().originalsStrings();
        String entityNamesAsString = String.join(",", entityNames);
        if (!Objects.equals(existing, entityNames)) {
            taskConfig.put("entity.names", entityNamesAsString);
        }
        log.debug("Generating task configuration for entities: {}", (Object) entityNamesAsString);
        return taskConfig;
    }

    protected abstract ConfigT createConfig(Map<String, String> var1);
}
