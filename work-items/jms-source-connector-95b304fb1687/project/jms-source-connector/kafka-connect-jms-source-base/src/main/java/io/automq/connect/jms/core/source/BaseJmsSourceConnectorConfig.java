package io.automq.connect.jms.core.source;

import io.automq.connect.utils.Strings;
import io.automq.connect.utils.config.ConfigUtils;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Map;

public class BaseJmsSourceConnectorConfig extends BaseJmsConnectorConfig {
    public static final String MESSAGE_SELECTOR_CONFIG = "jms.message.selector";
    public static final String MESSAGE_SELECTOR_DISPLAY = "Message Selector";
    private static final String MESSAGE_SELECTOR_DOC =
            "The `message selector"
                    + " <http://docs.oracle.com/javaee/6/api/javax/jms/Session.html"
                    + "#createConsumer(javax.jms.Destination,"
                    + " java.lang.String, boolean)>`_ that should be applied to messages in the"
                    + " destination.";
    public static final String SUBSCRIPTION_DURABLE_CONFIG = "jms.subscription.durable";
    public static final String SUBSCRIPTION_DURABLE_DISPLAY = "Durable Subscription";
    public static final Boolean SUBSCRIPTION_DURABLE_DEFAULT = Boolean.FALSE;
    private static final String SUBSCRIPTION_DURABLE_DOC =
            "Whether the subscription of the connector tasks to a JMS topic is durable or not."
                    + " Durable subscriptions require a subscription name to be set via"
                    + " ``jms.subscription.name``. ";
    public static final String SUBSCRIPTION_NAME_CONFIG = "jms.subscription.name";
    public static final String SUBSCRIPTION_NAME_DISPLAY = "Subscription Name";
    public static final String SUBSCRIPTION_SHARED_CONFIG = "jms.subscription.shared";
    public static final String SUBSCRIPTION_SHARED_DISPLAY = "Shared Subscription";
    public static final Boolean SUBSCRIPTION_SHARED_DEFAULT = Boolean.FALSE;
    private static final String SUBSCRIPTION_SHARED_DOC =
            "Whether the subscription of the connector tasks to a JMS topic is shared or not."
                    + " Shared subscriptions require a subscription name to be set via"
                    + " ``jms.subscription.name``";
    public static final String CHARACTER_SET_CONFIG = "character.encoding";
    private static final String CHARACTER_SET_DISPLAY = "Character Encoding";
    private static final String CHARACTER_SET_DEFAULT = StandardCharsets.UTF_8.name();
    private static final String CHARACTER_SET_DOC =
            "The character encoding to use while receiving the message.";
    public static final String TOPIC_CONFIG = "kafka.topic";
    public static final String TOPIC_DISPLAY = "Kafka Topic";
    private static final String TOPIC_DOC =
            "The name of the Kafka topic where the connector writes all records that were read from"
                    + " the JMS broker.";
    public static final String USE_PERMISSIVE_SCHEMA_CONFIG = "use.permissive.schema";
    public static final Boolean USE_PERMISSIVE_SCHEMA_DEFAULT = Boolean.FALSE;
    public static final String USE_PERMISSIVE_SCHEMA_DISPLAY = "Permissive Schema";
    public static final String USE_PERMISSIVE_SCHEMA_DOC =
            "Whether to use a more permissive schema with an optional messageID in the key and"
                    + " value. Defaults to ``false`` for compatibility with the old strict schema. If"
                    + " your JMS messages have null message IDs, then you must set this to ``true``.";
    public static final String BEHAVIOR_ON_ERROR_CONFIG = "behavior.on.error";
    public static final String BEHAVIOR_ON_ERROR_DEFAULT = "FAIL";
    public static final String BEHAVIOR_ON_ERROR_DISPLAY = "Behavior on Errors";
    public static final String BEHAVIOR_ON_ERROR_DOC =
            "Error handling behavior setting for the connector. Must be configured to one of the"
                    + " following: IGNORE, FAIL";
    protected static final String KAFKA_GROUP = "Kafka";
    protected static final String BEHAVIOR_GROUP = "Behavior On Errors";
    private final String messageSelector;
    private final String subscriptionName;
    public final String topic = this.getString("kafka.topic");
    public final boolean permissiveSchema;
    public final String behaviorOnError;

    public static ConfigDef addKafkaConfigs(ConfigDef configDef, String groupName) {
        if (groupName == null) {
            groupName = KAFKA_GROUP;
        }
        int orderInGroup = ConfigUtils.keysInGroup(configDef, groupName);
        configDef.define(
                TOPIC_CONFIG,
                ConfigDef.Type.STRING,
                ConfigDef.Importance.HIGH,
                TOPIC_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.LONG,
                TOPIC_DISPLAY);
        configDef.define(
                USE_PERMISSIVE_SCHEMA_CONFIG,
                ConfigDef.Type.BOOLEAN,
                (Object) USE_PERMISSIVE_SCHEMA_DEFAULT,
                ConfigDef.Importance.LOW,
                USE_PERMISSIVE_SCHEMA_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.SHORT,
                USE_PERMISSIVE_SCHEMA_DISPLAY);
        configDef.define(
                BEHAVIOR_ON_ERROR_CONFIG,
                ConfigDef.Type.STRING,
                (Object) BEHAVIOR_ON_ERROR_DEFAULT,
                (ConfigDef.Validator)
                        Validators.oneOf(
                                (String[]) new String[]{BEHAVIOR_ON_ERROR_DEFAULT, "IGNORE"}),
                ConfigDef.Importance.MEDIUM,
                BEHAVIOR_ON_ERROR_DOC,
                BEHAVIOR_GROUP,
                1,
                ConfigDef.Width.SHORT,
                BEHAVIOR_ON_ERROR_DISPLAY);
        return configDef;
    }

    public static ConfigDef addJmsTopicConfigs(ConfigDef configDef, String groupName) {
        return BaseJmsConnectorConfig.addJmsTopicConfigs(configDef, groupName);
    }

    public static ConfigDef addCredentialsConfigs(ConfigDef configDef, String groupName) {
        return BaseJmsConnectorConfig.addCredentialsConfigs(configDef, groupName);
    }

    public static ConfigDef addSessionConfigs(ConfigDef configDef, String groupName) {
        return BaseJmsSourceConnectorConfig.addSessionConfigs(configDef, groupName, false);
    }

    public static ConfigDef addSessionConfigs(
            ConfigDef configDef, String groupName, boolean supportsSharedSubscriptions) {
        if (groupName == null) {
            groupName = "JMS Session";
        }
        int orderInGroup = ConfigUtils.keysInGroup(configDef, groupName);
        configDef.define(
                CHARACTER_SET_CONFIG,
                ConfigDef.Type.STRING,
                (Object) CHARACTER_SET_DEFAULT,
                (ConfigDef.Validator)
                        Validators.oneOf(
                                (String[])
                                        new String[]{
                                                StandardCharsets.UTF_8.name(),
                                                StandardCharsets.ISO_8859_1.name(),
                                                StandardCharsets.US_ASCII.name(),
                                                StandardCharsets.UTF_16.name(),
                                                StandardCharsets.UTF_16BE.name(),
                                                StandardCharsets.UTF_16LE.name()
                                        }),
                ConfigDef.Importance.LOW,
                CHARACTER_SET_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                CHARACTER_SET_DISPLAY);
        configDef.define(
                SUBSCRIPTION_DURABLE_CONFIG,
                ConfigDef.Type.BOOLEAN,
                (Object) SUBSCRIPTION_DURABLE_DEFAULT,
                ConfigDef.Importance.MEDIUM,
                SUBSCRIPTION_DURABLE_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                SUBSCRIPTION_DURABLE_DISPLAY);
        String subscriptionsNameDoc =
                "The name of the JMS subscription. Supported only in durable subscriptions"
                        + " (``jms.subscription.durable = true``) "
                        + (supportsSharedSubscriptions
                        ? "and/or shared (``jms.subscription.shared = true``) "
                        : "")
                        + "and is applicable only to JMS topics.";
        configDef.define(
                SUBSCRIPTION_NAME_CONFIG,
                ConfigDef.Type.STRING,
                (Object) "",
                ConfigDef.Importance.MEDIUM,
                subscriptionsNameDoc,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.LONG,
                SUBSCRIPTION_NAME_DISPLAY);
        if (supportsSharedSubscriptions) {
            configDef.define(
                    SUBSCRIPTION_SHARED_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    (Object) SUBSCRIPTION_SHARED_DEFAULT,
                    ConfigDef.Importance.MEDIUM,
                    SUBSCRIPTION_SHARED_DOC,
                    groupName,
                    ++orderInGroup,
                    ConfigDef.Width.LONG,
                    SUBSCRIPTION_SHARED_DISPLAY);
        }
        configDef.define(
                MESSAGE_SELECTOR_CONFIG,
                ConfigDef.Type.STRING,
                (Object) "",
                ConfigDef.Importance.HIGH,
                MESSAGE_SELECTOR_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.LONG,
                MESSAGE_SELECTOR_DISPLAY);
        BaseJmsSourceConnectorConfig.addRetryConfigs(configDef);
        return configDef;
    }

    protected Charset characterSet() {
        return Charset.forName(this.getString(CHARACTER_SET_CONFIG));
    }

    public boolean isSubscriptionDurable() {
        return this.getBoolean(SUBSCRIPTION_DURABLE_CONFIG);
    }

    public boolean isSubscriptionShared() {
        return false;
    }

    public String getMessageSelector() {
        return this.messageSelector;
    }

    public String getSubscriptionName() {
        return this.subscriptionName;
    }

    public String getBehaviorOnError() {
        return this.behaviorOnError;
    }

    public BaseJmsSourceConnectorConfig(ConfigDef conf, Map<String, String> parsedConfig) {
        super(conf, parsedConfig);
        this.subscriptionName =
                Strings.isNullOrBlank(this.getString(SUBSCRIPTION_NAME_CONFIG))
                        ? this.getString(SUBSCRIPTION_NAME_CONFIG)
                        : this.getString(SUBSCRIPTION_NAME_CONFIG).trim();
        if (Strings.isNotBlank((String) this.subscriptionName)
                && this.getDestinationType() != BaseJmsConnectorConfig.DestinationType.TOPIC) {
            throw new ConfigException(
                    SUBSCRIPTION_NAME_CONFIG,
                    (Object) this.subscriptionName,
                    "Subscription name is available only for JMS topics");
        }
        boolean supportsSharedSubscriptions =
                conf.configKeys().containsKey(SUBSCRIPTION_SHARED_CONFIG);
        if ((this.isSubscriptionDurable() || this.isSubscriptionShared())
                && Strings.isNullOrBlank((String) this.subscriptionName)) {
            throw new ConfigException(
                    SUBSCRIPTION_NAME_CONFIG,
                    (Object) this.subscriptionName,
                    "Subscription name must be set for durable "
                            + (supportsSharedSubscriptions ? "and/or shared " : "")
                            + "subscriptions to JMS topics");
        }
        this.messageSelector = this.getString(MESSAGE_SELECTOR_CONFIG);
        this.permissiveSchema = this.getBoolean(USE_PERMISSIVE_SCHEMA_CONFIG);
        this.behaviorOnError = this.getString(BEHAVIOR_ON_ERROR_CONFIG);
    }
}
