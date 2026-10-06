package io.automq.connect.rabbitmq.sink;

import io.automq.connect.rabbitmq.sink.validation.RabbitMQSinkConfigValidation;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

public class RabbitMQSinkConnector extends SinkConnector {
    private RabbitMQSinkConnectorConfig config;

    @Override
    public void start(Map<String, String> settings) {
        config = new RabbitMQSinkConnectorConfig(settings);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return RabbitMQSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> configs = new ArrayList<>(maxTasks);
        for (int i = 0; i < maxTasks; i++) {
            configs.add(new HashMap<>(config.originalsStrings()));
        }
        return configs;
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return RabbitMQSinkConnectorConfig.config();
    }

    @Override
    public String version() {
        return "1.8.11";
    }

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        return new RabbitMQSinkConfigValidation(config(), connectorConfigs).validate();
    }
}
