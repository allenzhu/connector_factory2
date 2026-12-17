package io.automq.connect.aws.redshift.jdbc;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkTask;
import io.automq.connect.aws.redshift.jdbc.util.Version;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public abstract class JdbcSinkConnector extends SinkConnector {
    private static final Logger log = LoggerFactory.getLogger(JdbcSinkConnector.class);
    private Map<String, String> configProps;

    public Class<? extends Task> taskClass() {
        return JdbcSinkTask.class;
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        log.info("Setting task configurations for {} workers.", maxTasks);
        List<Map<String, String>> configs = new ArrayList<>(maxTasks);

        for (int i = 0; i < maxTasks; i++) {
            configs.add(this.configProps);
        }

        return configs;
    }

    public void start(Map<String, String> props) {
        this.configProps = props;
    }

    public void stop() {
    }

    public ConfigDef config() {
        return JdbcSinkConfig.CONFIG_DEF;
    }

    public Config validate(Map<String, String> connectorConfigs) {
        return super.validate(connectorConfigs);
    }

    public String version() {
        return Version.getVersion();
    }
}
