package io.automq.connect.cloud.storage.source;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnectorContext;

import java.util.List;
import java.util.Map;

public interface StorageSourceConnector {
    public void initialize(SourceConnectorContext var1);

    public void initialize(SourceConnectorContext var1, List<Map<String, String>> var2);

    public SourceConnectorContext context();

    public ConfigDef config();

    public void start(Map<String, String> var1);

    public List<Map<String, String>> taskConfigs(int var1);

    public void stop();

    public Class<? extends Task> taskClass();

    public String version();
}
