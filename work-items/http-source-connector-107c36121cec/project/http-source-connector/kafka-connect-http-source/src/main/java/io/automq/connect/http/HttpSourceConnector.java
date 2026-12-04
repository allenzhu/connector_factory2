package io.automq.connect.http;

import io.automq.connect.http.config.HttpSourceConfigValidation;
import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.rest.RestServiceSourceConnector;
import io.automq.connect.utils.Version;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public class HttpSourceConnector extends RestServiceSourceConnector<HttpSourceConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(HttpSourceConnector.class);

    protected HttpSourceConnectorConfig createConfig(Map<String, String> settings) {
        return new HttpSourceConnectorConfig(settings);
    }

    public Class<? extends Task> taskClass() {
        return HttpSourceTask.class;
    }

    public ConfigDef config() {
        return HttpSourceConnectorConfig.config().toConfigDef();
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        if (((HttpSourceConnectorConfig) this.connectorConfig()).entityNames().isEmpty()) {
            return Collections.singletonList(
                    ((HttpSourceConnectorConfig) this.connectorConfig()).originalsStrings());
        }
        return super.taskConfigs(maxTasks);
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }

    public Config validate(Map<String, String> connectorConfigs) {
        return new HttpSourceConfigValidation(this.config(), connectorConfigs).validate();
    }
}
