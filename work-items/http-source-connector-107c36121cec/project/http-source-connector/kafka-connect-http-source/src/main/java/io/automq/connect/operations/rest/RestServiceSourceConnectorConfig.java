package io.automq.connect.operations.rest;

import io.automq.connect.operations.Operation;
import io.automq.connect.operations.OperationConfig;
import io.automq.connect.operations.OperationOrder;
import io.automq.connect.operations.http.operation.HttpOperationConfig;
import io.automq.connect.utils.ConfigKeys;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Comparator;
import java.util.Map;

public class RestServiceSourceConnectorConfig extends HttpOperationConfig {
    public static final String TOPIC_NAME_PATTERN = "topic.name.pattern";
    private static final String TOPIC_NAME_PATTERN_DISPLAY = "Topic Name Pattern";
    private static final String TOPIC_NAME_PATTERN_DEFAULT = "${entityName}";
    private static final String TOPIC_NAME_PATTERN_DOC =
            "The pattern to use for the topic name, where the ``${entityName}`` literal will be"
                + " replaced with each entity name.";
    private final String topicNamePattern = this.getString("topic.name.pattern");

    protected RestServiceSourceConnectorConfig(ConfigDef configDef, Map<?, ?> originals) {
        super(configDef, originals);
    }

    public String topicName(String entityName) {
        return this.topicNamePattern.replaceAll("[$][{]entityName[}]", entityName);
    }

    public Comparator<Operation<?>> operationPrioritization() {
        return OperationOrder.earliestOperation();
    }

    public static ConfigKeys config() {
        ConfigKeys keys = new ConfigKeys();
        HttpOperationConfig.addServiceUrl((ConfigKeys) keys, (String) "Service");
        HttpOperationConfig.addEntities((ConfigKeys) keys, (String) "Service");
        HttpOperationConfig.addIpRestrictionConfigs((ConfigKeys) keys, (String) "Connection");
        RestServiceSourceConnectorConfig.addTopicNamePattern(keys, "Topics");
        OperationConfig.addLimits((ConfigKeys) keys, (String) "Limits");
        OperationConfig.addRetries((ConfigKeys) keys, (String) "Retries");
        HttpOperationConfig.addAuthorization((ConfigKeys) keys, (String) "Authorization");
        HttpOperationConfig.addSslSupport((ConfigKeys) keys, (String) "SSL");
        HttpOperationConfig.addProxy((ConfigKeys) keys, (String) "Proxy");
        return keys;
    }

    public static void addTopicNamePattern(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(TOPIC_NAME_PATTERN, ConfigDef.Type.STRING)
                .defaultValue((Object) TOPIC_NAME_PATTERN_DEFAULT)
                .documentation(TOPIC_NAME_PATTERN_DOC)
                .displayName(TOPIC_NAME_PATTERN_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .end();
    }

    public static void main(String[] args) {
        System.out.println(RestServiceSourceConnectorConfig.config().toConfigDef().toEnrichedRst());
    }
}
