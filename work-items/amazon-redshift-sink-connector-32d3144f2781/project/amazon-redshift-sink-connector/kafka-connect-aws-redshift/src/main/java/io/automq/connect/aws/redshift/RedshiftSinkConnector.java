package io.automq.connect.aws.redshift;

import io.automq.connect.aws.redshift.jdbc.JdbcSinkConnector;
import io.automq.connect.aws.redshift.validation.RedshiftConfigValidation;
import io.automq.connect.utils.Version;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;

import java.util.Map;

public class RedshiftSinkConnector extends JdbcSinkConnector {

    @Override
    public void start(Map<String, String> settings) {
        RedshiftSinkConnectorConfig config = new RedshiftSinkConnectorConfig(settings);
        super.start(config.originalsStrings());
    }

    @Override
    public ConfigDef config() {
        return RedshiftSinkConnectorConfig.config();
    }

    @Override
    public Class<? extends Task> taskClass() {
        return RedshiftSinkTask.class;
    }

    @Override
    public String version() {
        return Version.forClass(this.getClass());
    }

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        return new RedshiftConfigValidation(this.config(), connectorConfigs).validate();
    }
}
