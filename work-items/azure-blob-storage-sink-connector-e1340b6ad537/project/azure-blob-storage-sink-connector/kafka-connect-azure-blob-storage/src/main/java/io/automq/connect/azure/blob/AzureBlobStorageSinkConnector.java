package io.automq.connect.azure.blob;

import io.automq.connect.azure.storage.validation.Validations;
import io.automq.connect.utils.Version;
import io.automq.connect.utils.validators.all.ConfigValidation;
import io.confluent.connect.storage.partitioner.FieldPartitionerValidator;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AzureBlobStorageSinkConnector extends SinkConnector {
    private static final Logger log = LoggerFactory.getLogger(AzureBlobStorageSinkConnector.class);
    AzureBlobStorageSinkConnectorConfig config;
    Map<String, String> configProps;

    public void start(Map<String, String> settings) {
        this.configProps = settings;
        this.config = new AzureBlobStorageSinkConnectorConfig(settings);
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
        log.info("Shutting down AzureBlobStorageSinkConnector {}", this.config.name());
    }

    public ConfigDef config() {
        return AzureBlobStorageSinkConnectorConfig.configDef();
    }

    public Class<? extends Task> taskClass() {
        return AzureBlobStorageSinkTask.class;
    }

    public String version() {
        return Version.forClass(getClass());
    }

    public Config validate(Map<String, String> connectorConfigs) {
        Config config =
            new ConfigValidation(this.config(), connectorConfigs, Validations::validateAll)
                                                                                           .validate();
        return new FieldPartitionerValidator(connectorConfigs, config).validate();
    }
}
