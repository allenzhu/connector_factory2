package io.automq.connect.http;

import io.automq.connect.http.config.HttpSinkConfig;
import io.automq.connect.utils.Version;
import io.automq.connect.utils.validators.all.ConfigValidation;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public final class HttpSinkConnector extends SinkConnector {
    private static final Logger log = LoggerFactory.getLogger(HttpSinkConnector.class);
    private Map<String, String> configProps;
    HttpSinkConfig config;

    public Class<? extends Task> taskClass() {
        return HttpSinkTask.class;
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        log.info("Setting task configurations for {} workers.", (Object) maxTasks);
        return Collections.nCopies(maxTasks, this.configProps);
    }

    public void start(Map<String, String> props) {
        this.doStart(props);
    }

    void doStart(Map<String, String> props) {
        this.configProps = props;
        this.config = new HttpSinkConfig(props);
    }

    public void stop() {
    }

    public ConfigDef config() {
        return HttpSinkConfig.config();
    }

    public Config validate(Map<String, String> connectorConfigs) {
        return new ConfigValidation(
                this.config(),
                connectorConfigs,
                new ConfigValidation.ConfigValidator[]{
                        new UrlIpValidator("http.api.url"),
                        new OAuth2Validator(),
                        new Oauth2JwtValidator(connectorConfigs),
                        new HeadersValidator("headers", "header.separator"),
                        new BatchSizeValidator(),
                        new UrlTemplateParamsValidator()
                })
                .validate();
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }
}
