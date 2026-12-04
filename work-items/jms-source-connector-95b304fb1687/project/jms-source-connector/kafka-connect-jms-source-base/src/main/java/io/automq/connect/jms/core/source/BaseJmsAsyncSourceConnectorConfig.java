package io.automq.connect.jms.core.source;

import io.automq.connect.utils.Strings;
import io.automq.connect.utils.config.ConfigUtils;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.util.Map;

public class BaseJmsAsyncSourceConnectorConfig extends BaseJmsSourceConnectorConfig {
    protected static final String EXACTLY_ONCE_SUPPORT_GROUP = "Exactly Once Support";
    public static final String STATE_TOPIC_NAME = "state.topic.name";
    protected static final String STATE_TOPIC_NAME_DOC =
            "The name of the topic to be used in the IBM MQ system to be able to enable EOS"
                    + " support. The connector will use the data to guarantee eos guarantees on"
                    + " restarts. Configuring this config name will make the connector a EOS"
                    + " connector.";
    protected static final String STATE_TOPIC_NAME_DISPLAY = "State topic name";
    public static final String RECEIVER_THREADS_CONFIG = "receiver.threads";
    public static final int RECEIVER_THREADS_DEFAULT = 1;
    public static final String RECEIVER_THREADS_DISPLAY = "Number of Receiver Threads";
    public static final String RECEIVER_THREADS_DOC =
            "The number of concurrent threads with which JMS messages should be received using a"
                    + " singleJMS connection. The default is ``1``, meaning just one thread will"
                    + " receive all JMS messages for the task's active connection. Increasing the"
                    + " number of receive threads may improve performance by concurrently receiving JMS"
                    + " messages.";

    public static ConfigDef addReceiverThreads(ConfigDef configDef, String groupName, String doc) {
        if (groupName == null) {
            groupName = "Kafka";
        }
        int orderInGroup = ConfigUtils.keysInGroup(configDef, groupName);
        configDef.define(
                RECEIVER_THREADS_CONFIG,
                ConfigDef.Type.INT,
                (Object) 1,
                (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                ConfigDef.Importance.HIGH,
                doc != null ? doc : RECEIVER_THREADS_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.LONG,
                RECEIVER_THREADS_DISPLAY);
        return configDef;
    }

    public static ConfigDef addEosConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        configDef.define(
                STATE_TOPIC_NAME,
                ConfigDef.Type.STRING,
                (Object) "",
                ConfigDef.Importance.MEDIUM,
                STATE_TOPIC_NAME_DOC,
                EXACTLY_ONCE_SUPPORT_GROUP,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                STATE_TOPIC_NAME_DISPLAY);
        return configDef;
    }

    public BaseJmsAsyncSourceConnectorConfig(ConfigDef conf, Map<String, String> parsedConfig) {
        super(conf, parsedConfig);
        int maxPendingMessages = this.maxPending();
        int maxPendingPerConsumerSession = maxPendingMessages / this.consumerThreadCount();
        if (maxPendingPerConsumerSession < 1) {
            throw new ConfigException(
                    "max.pending.messages",
                    (Object) maxPendingMessages,
                    "max.pending.messages should be greater or equal to receiverThreads"
                            + " configured");
        }
    }

    public int consumerThreadCount() {
        return this.getInt(RECEIVER_THREADS_CONFIG);
    }

    public String getStateTopicName() {
        return this.getString(STATE_TOPIC_NAME);
    }

    public boolean isEosConfigured() {
        return !Strings.isNullOrEmpty((String) this.getStateTopicName());
    }
}
