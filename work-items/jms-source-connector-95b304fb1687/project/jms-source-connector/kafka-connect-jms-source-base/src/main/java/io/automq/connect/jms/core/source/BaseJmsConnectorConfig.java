package io.automq.connect.jms.core.source;

import io.automq.connect.utils.config.ConfigUtils;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class BaseJmsConnectorConfig extends AbstractConfig {
    public static final String DESTINATION_NAME_CONFIG = "jms.destination.name";
    public static final String DESTINATION_NAME_DISPLAY = "Destination Name";
    protected static final String DESTINATION_NAME_DOC =
            "The name of the JMS destination (queue or topic) to read from.";
    public static final String DESTINATION_TYPE_CONFIG = "jms.destination.type";
    public static final String DESTINATION_TYPE_DISPLAY = "Destination Type";
    protected static final String DESTINATION_TYPE_DOC =
            "The type of JMS destination, which is either `queue` or `topic`.";
    public static final String BATCH_SIZE_CONFIG = "batch.size";
    public static final String BATCH_SIZE_DISPLAY = "Batch Size";
    public static final int BATCH_SIZE_DEFAULT = 1024;
    protected static final String BATCH_SIZE_DOC =
            "The maximum number of records that a connector task may read from the JMS broker"
                    + " before writing to Kafka. The task holds these records until they are"
                    + " acknowledged in Kafka, so this may affect memory usage.";
    public static final String MAX_PENDING_CONFIG = "max.pending.messages";
    public static final String MAX_PENDING_DISPLAY = "Unacknowledged Messages Limit";
    public static final int MAX_PENDING_DEFAULT = 4096;
    protected static final String MAX_PENDING_DOC =
            "The maximum number of messages per task that can be received from JMS brokers and"
                    + " produced to Kafka before the task acknowledges the JMS session/messages. If the"
                    + " task fails and is restarted, this is the maximum number of JMS messages the"
                    + " task may duplicate in Kafka. This is typically set larger than ``batch.size``."
                    + " A smaller value than ``batch.size`` limits the size of the batches.";
    public static final String MAX_POLL_DURATION_MS_CONFIG = "max.poll.duration";
    public static final String MAX_POLL_DURATION_MS_DISPLAY =
            "Maximum time to wait for a single poll in milliseconds.";
    public static final int MAX_POLL_DURATION_MS_DEFAULT = 60000;
    protected static final String MAX_POLL_DURATION_MS_DOC =
            "The maximum amount of time each task can build a batch. The batch is closed and sent"
                    + " to Kafka if not enough messages are read during the time allotted. This helps"
                    + " limit connector lag when the JMS queue/topic has a lower throughput.";
    public static final String USERNAME_CONFIG = "java.naming.security.principal";
    public static final String USERNAME_DISPLAY = "Username";
    protected static final String USERNAME_DOC =
            "The security principal to connect with. This is typically a username. See"
                    + " `Context.SECURITY_PRINCIPAL"
                    + " <https://docs.oracle.com/javase/7/docs/api/javax/naming/Context.html#SECURITY_PRINCIPAL>`_"
                    + " for more details. The documentation for your JMS provider will be helpful as"
                    + " well.";
    public static final String PASSWORD_CONFIG = "java.naming.security.credentials";
    public static final String PASSWORD_DISPLAY = "Password";
    protected static final String PASSWORD_DOC =
            "The security credentials to connect with. This is typically a password. See"
                    + " `Context.SECURITY_CREDENTIALS"
                    + " <https://docs.oracle.com/javase/7/docs/api/javax/naming/Context.html#SECURITY_CREDENTIALS>`_"
                    + " for more details. The documentation for your JMS provider will be helpful as"
                    + " well.";
    public static final String MAX_TOTAL_RETRY_TIME_MS_CONFIG = "max.retry.time";
    public static final long MAX_TOTAL_RETRY_TIME_MS_DEFAULT = TimeUnit.HOURS.toMillis(1L);
    public static final String MAX_TOTAL_RETRY_TIME_MS_DISPLAY = "Max Retry Time in Milliseconds";
    public static final String MAX_TOTAL_RETRY_TIME_MS_DOC =
            "The maximum total time in milliseconds the connector will retry when receiving a"
                    + " retriable exception. This value must be at least 100 milliseconds if retry"
                    + " functionality is desired. If a value of less than 100 milliseconds is"
                    + " configured, it will be assumed that no retry functionality is"
                    + " desired.Additionally, some retriable exceptions will require establishing a new"
                    + " JMS session";
    public static final Duration MIN_JMS_RECEIVE_BLOCK_DURATION = Duration.ofMillis(10L);
    public static final Duration MAX_JMS_RECEIVE_BLOCK_DURATION = Duration.ofMinutes(30L);
    public static final String JMS_RECEIVE_BLOCK_DURATION_MS_CONFIG = "jms.receive.block.duration";
    public static final long JMS_RECEIVE_BLOCK_DURATION_MS_DEFAULT = TimeUnit.SECONDS.toMillis(5L);
    public static final String JMS_RECEIVE_BLOCK_DURATION_MS_DISPLAY =
            "Receive block time in milliseconds";
    public static final String JMS_RECEIVE_BLOCK_DURATION_MS_DOC =
            "Maximum time in milliseconds a JMS receive call will be blocked. Setting this value"
                    + " helps in reducing the number of empty receive calls, the call will be blocked"
                    + " until the task receives a message. This value could be in the range of "
                    + MIN_JMS_RECEIVE_BLOCK_DURATION.toMillis()
                    + " milliseconds to "
                    + MAX_JMS_RECEIVE_BLOCK_DURATION.toMillis()
                    + " milliseconds";
    public static final String MAX_KAFKA_RECORD_COMMIT_TIMEOUT_CONFIG = "max.record.commit.timeout";
    private static final String MAX_KAFKA_RECORD_COMMIT_TIMEOUT_DOC =
            "Maximum amount of time in minutes to wait for records to be committed in kafka before"
                    + " failing the connector";
    private static final String MAX_KAFKA_RECORD_COMMIT_TIMEOUT_DISPLAY =
            "Max Record Commit Timeout";
    private static final int MAX_KAFKA_RECORD_COMMIT_TIMEOUT_DEFAULT = 10;
    public static final String INITIAL_POLL_WAIT_TIME_CONFIG = "initial.poll.wait.time.ms";
    public static final String INITIAL_POLL_WAIT_TIME_DISPLAY = "Initial Poll Wait Time (ms)";
    public static final int INITIAL_POLL_WAIT_TIME_DEFAULT = 5000;
    protected static final String INITIAL_POLL_WAIT_TIME_DOC =
            "The initial amount of time in milliseconds to wait when polling for new messages"
                    + " before switching to a shorter poll interval. This helps reduce the number of"
                    + " empty poll attempts during startup or when the queue is empty.";
    protected static final String JMS_GROUP = "JMS Connection";
    protected static final String SESSION_GROUP = "JMS Session";
    protected static final String RETRY_GROUP = "Retry";
    public static final Duration MAX_TIME_BETWEEN_RETRIES = Duration.ofMinutes(1L);
    public static final Duration MIN_TIME_BETWEEN_RETRIES = Duration.ofMillis(100L);
    public final String destinationName = this.getString("jms.destination.name");
    private final DestinationType destinationType =
            DestinationType.valueOf(this.getString("jms.destination.type").toUpperCase());

    public static ConfigDef addJmsTopicConfigs(ConfigDef configDef, String groupName) {
        if (groupName == null) {
            groupName = SESSION_GROUP;
        }
        int orderInGroup = ConfigUtils.keysInGroup(configDef, groupName);
        configDef.define(
                DESTINATION_NAME_CONFIG,
                ConfigDef.Type.STRING,
                ConfigDef.Importance.HIGH,
                DESTINATION_NAME_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.LONG,
                DESTINATION_NAME_DISPLAY);
        configDef.define(
                DESTINATION_TYPE_CONFIG,
                ConfigDef.Type.STRING,
                (Object) DestinationType.QUEUE.name(),
                (ConfigDef.Validator)
                        Validators.oneStringOf(DestinationType.getNames(), (boolean) false),
                ConfigDef.Importance.HIGH,
                DESTINATION_TYPE_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                DESTINATION_TYPE_DISPLAY,
                Recommenders.anyOf(
                        (Object[])
                                new Object[]{
                                        DestinationType.TOPIC.name(), DestinationType.QUEUE.name()
                                }));
        configDef.define(
                BATCH_SIZE_CONFIG,
                ConfigDef.Type.INT,
                (Object) 1024,
                (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                ConfigDef.Importance.LOW,
                BATCH_SIZE_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                BATCH_SIZE_DISPLAY);
        configDef.define(
                MAX_PENDING_CONFIG,
                ConfigDef.Type.INT,
                (Object) 4096,
                (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                ConfigDef.Importance.LOW,
                MAX_PENDING_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                MAX_PENDING_DISPLAY);
        configDef.define(
                MAX_POLL_DURATION_MS_CONFIG,
                ConfigDef.Type.INT,
                (Object) 60000,
                (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                ConfigDef.Importance.LOW,
                MAX_POLL_DURATION_MS_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                MAX_POLL_DURATION_MS_DISPLAY);
        configDef.define(
                JMS_RECEIVE_BLOCK_DURATION_MS_CONFIG,
                ConfigDef.Type.LONG,
                (Object) JMS_RECEIVE_BLOCK_DURATION_MS_DEFAULT,
                (ConfigDef.Validator)
                        ConfigDef.Range.between(
                                (Number) MIN_JMS_RECEIVE_BLOCK_DURATION.toMillis(),
                                (Number) MAX_JMS_RECEIVE_BLOCK_DURATION.toMillis()),
                ConfigDef.Importance.LOW,
                JMS_RECEIVE_BLOCK_DURATION_MS_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                JMS_RECEIVE_BLOCK_DURATION_MS_DISPLAY);
        configDef.define(
                INITIAL_POLL_WAIT_TIME_CONFIG,
                ConfigDef.Type.INT,
                (Object) 5000,
                (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                ConfigDef.Importance.LOW,
                INITIAL_POLL_WAIT_TIME_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                INITIAL_POLL_WAIT_TIME_DISPLAY);
        configDef.define(
                MAX_KAFKA_RECORD_COMMIT_TIMEOUT_CONFIG,
                ConfigDef.Type.INT,
                (Object) 10,
                (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                ConfigDef.Importance.LOW,
                MAX_KAFKA_RECORD_COMMIT_TIMEOUT_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                MAX_KAFKA_RECORD_COMMIT_TIMEOUT_DISPLAY);
        return configDef;
    }

    public static ConfigDef addCredentialsConfigs(ConfigDef configDef, String groupName) {
        if (groupName == null) {
            groupName = JMS_GROUP;
        }
        int orderInGroup = ConfigUtils.keysInGroup(configDef, groupName);
        configDef.define(
                USERNAME_CONFIG,
                ConfigDef.Type.STRING,
                "",
                ConfigDef.Importance.HIGH,
                USERNAME_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                USERNAME_DISPLAY);
        configDef.define(
                PASSWORD_CONFIG,
                ConfigDef.Type.PASSWORD,
                "",
                ConfigDef.Importance.HIGH,
                PASSWORD_DOC,
                groupName,
                ++orderInGroup,
                ConfigDef.Width.MEDIUM,
                PASSWORD_DISPLAY);
        return configDef;
    }

    public static ConfigDef addRetryConfigs(ConfigDef configDef) {
        int orderInGroup = ConfigUtils.keysInGroup(configDef, RETRY_GROUP);
        configDef.define(
                MAX_TOTAL_RETRY_TIME_MS_CONFIG,
                ConfigDef.Type.LONG,
                (Object) MAX_TOTAL_RETRY_TIME_MS_DEFAULT,
                ConfigDef.Importance.LOW,
                MAX_TOTAL_RETRY_TIME_MS_DOC,
                RETRY_GROUP,
                ++orderInGroup,
                ConfigDef.Width.SHORT,
                MAX_TOTAL_RETRY_TIME_MS_DISPLAY);
        return configDef;
    }

    public BaseJmsConnectorConfig(ConfigDef config, Map<String, String> parsedConfig) {
        super(config, parsedConfig);
    }

    protected String username() {
        return this.getString(USERNAME_CONFIG);
    }

    protected String password() {
        return this.getPassword(PASSWORD_CONFIG).value();
    }

    protected int batchSize() {
        return this.getInt(BATCH_SIZE_CONFIG);
    }

    protected int maxPending() {
        return this.getInt(MAX_PENDING_CONFIG);
    }

    protected int maxPollDuration() {
        return this.getInt(MAX_POLL_DURATION_MS_CONFIG);
    }

    protected boolean hasRetriesEnabled() {
        return this.getLong(MAX_TOTAL_RETRY_TIME_MS_CONFIG) >= MIN_TIME_BETWEEN_RETRIES.toMillis();
    }

    protected long maxRetryTimeMs() {
        return this.hasRetriesEnabled() ? this.getLong(MAX_TOTAL_RETRY_TIME_MS_CONFIG) : 0L;
    }

    protected Duration maxTotalTimeToRetry() {
        return Duration.ofMillis(this.maxRetryTimeMs());
    }

    protected Duration maxTimeToWaitBetweenRetries() {
        return this.hasRetriesEnabled() ? MAX_TIME_BETWEEN_RETRIES : Duration.ZERO;
    }

    protected Duration minTimeToWaitBetweenRetries() {
        return this.hasRetriesEnabled() ? MIN_TIME_BETWEEN_RETRIES : Duration.ZERO;
    }

    protected Duration jmsReceiveBlockDuration() {
        return Duration.ofMillis(this.getLong(JMS_RECEIVE_BLOCK_DURATION_MS_CONFIG));
    }

    protected int maxKafkaRecordCommitTimeout() {
        return this.getInt(MAX_KAFKA_RECORD_COMMIT_TIMEOUT_CONFIG);
    }

    public Duration initialPollWaitTime() {
        return Duration.ofMillis(this.getInt(INITIAL_POLL_WAIT_TIME_CONFIG).intValue());
    }

    public DestinationType getDestinationType() {
        return this.destinationType;
    }

    public static enum DestinationType {
        QUEUE,
        TOPIC;

        public static List<String> getNames() {
            return Arrays.stream((DestinationType[]) DestinationType.class.getEnumConstants())
                    .map(Enum::name)
                    .collect(Collectors.toList());
        }
    }
}
