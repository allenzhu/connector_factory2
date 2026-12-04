package io.automq.connect.rabbitmq;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.automq.connect.rabbitmq.common.RabbitMQConnectorConfig;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

/** Connector-specific queue, routing, batching and consumer settings. */
public class RabbitMQSourceConnectorConfig extends RabbitMQConnectorConfig {
    public static final String TOPIC_CONF = "kafka.topic";
    public static final String QUEUE_CONF = "rabbitmq.queue";
    public static final String QUEUE_TOPIC_MAP_CONF = "rabbitmq.queue.topic.map";
    public static final String PREFETCH_COUNT_CONF = "rabbitmq.prefetch.count";
    public static final String PREFETCH_GLOBAL_CONF = "rabbitmq.prefetch.global";
    public static final String BATCH_SIZE_CONF = "batch.size";
    public static final String BACKOFF_TIME_MS_CONFIG = "backoff.time.ms";
    public static final String QUEUE_FAILURE_TOLERANCE_CONF = "rabbitmq.queue.failure.tolerance";
    public static final String FAIL_FAST = "fail-fast";
    public static final String SKIP_AND_CONTINUE = "skip-and-continue";
    public static final String MAX_QUEUES_PER_TASK_CONF = "rabbitmq.max.queue.per.task";
    public static final String CONSUMER_MODE_CONF = "rabbitmq.queue.consumer.mode";
    public static final String CONSUMER_MODE_DEDICATED = "dedicated";
    public static final String CONSUMER_MODE_SHARED = "shared";
    public static final String GROUP_SOURCE = "Source";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public final String kafkaTopic = getString(TOPIC_CONF);
    public final List<String> queues = dedupQueues(getList(QUEUE_CONF));
    public final Map<String, String> queueTopicMap = parseQueueTopicMap(getString(QUEUE_TOPIC_MAP_CONF));
    public final int prefetchCount = getInt(PREFETCH_COUNT_CONF);
    public final boolean prefetchGlobal = getBoolean(PREFETCH_GLOBAL_CONF);
    public final int batchSize = getInt(BATCH_SIZE_CONF);
    public final int backoffTimeMs = getInt(BACKOFF_TIME_MS_CONFIG);
    public final String queueFailureTolerance = getString(QUEUE_FAILURE_TOLERANCE_CONF);
    public final int maxQueuesPerTask = getInt(MAX_QUEUES_PER_TASK_CONF);
    public final String consumerMode = getString(CONSUMER_MODE_CONF);

    public RabbitMQSourceConnectorConfig(Map<String, String> settings) {
        super(config(), settings);
    }

    static List<String> dedupQueues(List<String> configuredQueues) {
        if (configuredQueues == null || configuredQueues.isEmpty()) {
            return configuredQueues == null ? Collections.emptyList() : configuredQueues;
        }
        LinkedHashSet<String> unique = new LinkedHashSet<>(configuredQueues);
        return Collections.unmodifiableList(new ArrayList<>(unique));
    }

    private static Map<String, String> parseQueueTopicMap(String json) {
        if (json == null || json.trim().isEmpty()) {
            return Collections.emptyMap();
        }
        try {
            Map<String, String> parsed = OBJECT_MAPPER.readValue(
                json, new TypeReference<LinkedHashMap<String, String>>() {
                });
            return parsed == null ? Collections.emptyMap() : Collections.unmodifiableMap(parsed);
        } catch (Exception exception) {
            throw new ConfigException(QUEUE_TOPIC_MAP_CONF, json,
                "Failed to parse as JSON object of string-to-string: " + exception.getMessage());
        }
    }

    public String topicFor(String queue) {
        return queueTopicMap.getOrDefault(queue, kafkaTopic);
    }

    public static ConfigDef config() {
        return RabbitMQConnectorConfig.config()
            .define(
                TOPIC_CONF,
                ConfigDef.Type.STRING,
                ConfigDef.NO_DEFAULT_VALUE,
                ConfigDef.Importance.HIGH,
                "Kafka topic to write the messages to.",
                GROUP_SOURCE,
                1,
                ConfigDef.Width.SHORT,
                TOPIC_CONF)
            .define(
                PREFETCH_COUNT_CONF,
                ConfigDef.Type.INT,
                500,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.MEDIUM,
                "Maximum number of unacknowledged messages delivered to a consumer.",
                GROUP_SOURCE,
                2,
                ConfigDef.Width.SHORT,
                PREFETCH_COUNT_CONF)
            .define(
                PREFETCH_GLOBAL_CONF,
                ConfigDef.Type.BOOLEAN,
                false,
                ConfigDef.Importance.MEDIUM,
                "Apply prefetch to the entire channel rather than each consumer.",
                GROUP_SOURCE,
                3,
                ConfigDef.Width.SHORT,
                PREFETCH_GLOBAL_CONF)
            .define(
                QUEUE_CONF,
                ConfigDef.Type.LIST,
                ConfigDef.NO_DEFAULT_VALUE,
                ConfigDef.Importance.HIGH,
                "Comma-separated list of RabbitMQ queues to read from.",
                GROUP_SOURCE,
                4,
                ConfigDef.Width.LONG,
                QUEUE_CONF)
            .define(
                QUEUE_TOPIC_MAP_CONF,
                ConfigDef.Type.STRING,
                "",
                ConfigDef.Importance.MEDIUM,
                "JSON object mapping RabbitMQ queue names to Kafka topics.",
                GROUP_SOURCE,
                5,
                ConfigDef.Width.LONG,
                QUEUE_TOPIC_MAP_CONF)
            .define(
                BATCH_SIZE_CONF,
                ConfigDef.Type.INT,
                1024,
                ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.MEDIUM,
                "Maximum records returned by each poll.",
                GROUP_SOURCE,
                6,
                ConfigDef.Width.SHORT,
                BATCH_SIZE_CONF)
            .define(
                BACKOFF_TIME_MS_CONFIG,
                ConfigDef.Type.INT,
                100,
                ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.MEDIUM,
                "Milliseconds to wait when no records are available.",
                GROUP_SOURCE,
                7,
                ConfigDef.Width.SHORT,
                BACKOFF_TIME_MS_CONFIG)
            .define(
                QUEUE_FAILURE_TOLERANCE_CONF,
                ConfigDef.Type.STRING,
                FAIL_FAST,
                ConfigDef.ValidString.in(FAIL_FAST, SKIP_AND_CONTINUE),
                ConfigDef.Importance.HIGH,
                "How to handle queues that cannot be subscribed to.",
                GROUP_SOURCE,
                8,
                ConfigDef.Width.SHORT,
                QUEUE_FAILURE_TOLERANCE_CONF)
            .define(
                MAX_QUEUES_PER_TASK_CONF,
                ConfigDef.Type.INT,
                10,
                ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.LOW,
                "Upper bound on queues assigned to one task.",
                GROUP_SOURCE,
                9,
                ConfigDef.Width.SHORT,
                MAX_QUEUES_PER_TASK_CONF)
            .define(
                CONSUMER_MODE_CONF,
                ConfigDef.Type.STRING,
                CONSUMER_MODE_DEDICATED,
                ConfigDef.ValidString.in(CONSUMER_MODE_DEDICATED, CONSUMER_MODE_SHARED),
                ConfigDef.Importance.LOW,
                "How queues are distributed across tasks.",
                GROUP_SOURCE,
                10,
                ConfigDef.Width.SHORT,
                CONSUMER_MODE_CONF);
    }
}
