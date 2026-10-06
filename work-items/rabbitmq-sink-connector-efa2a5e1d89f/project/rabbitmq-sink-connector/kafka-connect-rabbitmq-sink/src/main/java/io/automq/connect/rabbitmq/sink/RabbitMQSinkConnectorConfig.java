package io.automq.connect.rabbitmq.sink;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.automq.connect.rabbitmq.common.RabbitMQConnectorConfig;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public class RabbitMQSinkConnectorConfig extends RabbitMQConnectorConfig {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public static final String DESTINATION_EXCHANGE_CONFIG = "rabbitmq.exchange";
    public static final String MESSAGE_ROUTING_KEY_CONFIG = "rabbitmq.routing.key";
    public static final String DELIVERY_MODE_CONFIG = "rabbitmq.delivery.mode";
    public static final String FORWARD_KAFKA_KEY_CONFIG = "rabbitmq.forward.kafka.key";
    public static final String FORWARD_KAFKA_METADATA_CONFIG = "rabbitmq.forward.kafka.metadata";
    public static final String FORWARD_KAFKA_HEADERS_CONFIG = "rabbitmq.forward.kafka.headers";
    public static final String TOPIC_QUEUE_MAP_CONFIG = "rabbitmq.topic.queue.map";
    public static final String PUBLISH_MAX_BATCH_SIZE_CONFIG = "rabbitmq.publish.max.batch.size";
    public static final String PUBLISH_TIMEOUT_CONFIG = "rabbitmq.publish.ack.timeout";
    public static final String PUBLISH_RETRIES_CONFIG = "rabbitmq.publish.max.retries";

    private final Map<String, String> topicQueueMap;

    public RabbitMQSinkConnectorConfig(Map<?, ?> originals) {
        super(config(), originals);
        topicQueueMap = parseTopicQueueMap(getString(TOPIC_QUEUE_MAP_CONFIG));
    }

    public static ConfigDef config() {
        return RabbitMQConnectorConfig.config()
                                      .define(DESTINATION_EXCHANGE_CONFIG,
                                          ConfigDef.Type.STRING,
                                          ConfigDef.NO_DEFAULT_VALUE,
                                          ConfigDef.Importance.HIGH,
                                          "Destination RabbitMQ exchange for unmapped topics.")
                                      .define(MESSAGE_ROUTING_KEY_CONFIG,
                                          ConfigDef.Type.STRING,
                                          ConfigDef.NO_DEFAULT_VALUE,
                                          ConfigDef.Importance.HIGH,
                                          "RabbitMQ routing key for unmapped topics.")
                                      .define(DELIVERY_MODE_CONFIG,
                                          ConfigDef.Type.STRING,
                                          ConfigDef.NO_DEFAULT_VALUE,
                                          ConfigDef.ValidString.in(DeliveryMode.PERSISTENT.name(),
                                              DeliveryMode.TRANSIENT.name()),
                                          ConfigDef.Importance.HIGH,
                                          "RabbitMQ message delivery mode.")
                                      .define(FORWARD_KAFKA_KEY_CONFIG,
                                          ConfigDef.Type.BOOLEAN,
                                          false,
                                          ConfigDef.Importance.LOW,
                                          "Forward the Kafka key as the RabbitMQ correlation ID.")
                                      .define(FORWARD_KAFKA_METADATA_CONFIG,
                                          ConfigDef.Type.BOOLEAN,
                                          false,
                                          ConfigDef.Importance.LOW,
                                          "Forward Kafka topic, partition, and offset as RabbitMQ headers.")
                                      .define(FORWARD_KAFKA_HEADERS_CONFIG,
                                          ConfigDef.Type.BOOLEAN,
                                          false,
                                          ConfigDef.Importance.LOW,
                                          "Forward Kafka headers with a kafka- prefix.")
                                      .define(TOPIC_QUEUE_MAP_CONFIG,
                                          ConfigDef.Type.STRING,
                                          "",
                                          ConfigDef.Importance.MEDIUM,
                                          "JSON object mapping Kafka topics directly to RabbitMQ queues.")
                                      .define(PUBLISH_MAX_BATCH_SIZE_CONFIG,
                                          ConfigDef.Type.INT,
                                          100,
                                          ConfigDef.Range.atLeast(1),
                                          ConfigDef.Importance.MEDIUM,
                                          "Maximum publisher-confirm batch size.")
                                      .define(PUBLISH_TIMEOUT_CONFIG,
                                          ConfigDef.Type.INT,
                                          10000,
                                          ConfigDef.Range.atLeast(0),
                                          ConfigDef.Importance.MEDIUM,
                                          "Publisher-confirm timeout in milliseconds.")
                                      .define(PUBLISH_RETRIES_CONFIG,
                                          ConfigDef.Type.INT,
                                          1,
                                          ConfigDef.Range.atLeast(0),
                                          ConfigDef.Importance.MEDIUM,
                                          "Number of publisher-confirm retries.");
    }

    public String exchange() {
        return getString(DESTINATION_EXCHANGE_CONFIG);
    }

    public String routingKey() {
        return getString(MESSAGE_ROUTING_KEY_CONFIG);
    }

    public DeliveryMode deliveryMode() {
        return DeliveryMode.valueOf(getString(DELIVERY_MODE_CONFIG).toUpperCase(Locale.ROOT));
    }

    public boolean forwardKafkaKey() {
        return getBoolean(FORWARD_KAFKA_KEY_CONFIG);
    }

    public boolean forwardKafkaMetadata() {
        return getBoolean(FORWARD_KAFKA_METADATA_CONFIG);
    }

    public boolean forwardKafkaHeaders() {
        return getBoolean(FORWARD_KAFKA_HEADERS_CONFIG);
    }

    public Map<String, String> topicQueueMap() {
        return topicQueueMap;
    }

    public int maxBatchSize() {
        return getInt(PUBLISH_MAX_BATCH_SIZE_CONFIG);
    }

    public int timeout() {
        return getInt(PUBLISH_TIMEOUT_CONFIG);
    }

    public int retries() {
        return getInt(PUBLISH_RETRIES_CONFIG);
    }

    private static Map<String, String> parseTopicQueueMap(String json) {
        if (json == null || json.trim().isEmpty()) {
            return Collections.emptyMap();
        }
        try {
            Map<String, String> parsed = OBJECT_MAPPER.readValue(
                json, new TypeReference<LinkedHashMap<String, String>>() {
                });
            return parsed == null ? Collections.emptyMap() : Collections.unmodifiableMap(parsed);
        } catch (Exception e) {
            throw new ConfigException(TOPIC_QUEUE_MAP_CONFIG, json,
                "Failed to parse as a JSON object of string-to-string values: " + e.getMessage());
        }
    }
}
