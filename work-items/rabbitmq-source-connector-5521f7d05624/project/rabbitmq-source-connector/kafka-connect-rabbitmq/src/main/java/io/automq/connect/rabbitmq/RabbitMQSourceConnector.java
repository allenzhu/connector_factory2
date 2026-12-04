package io.automq.connect.rabbitmq;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Kafka Connect source connector that consumes messages from RabbitMQ queues. */
public class RabbitMQSourceConnector extends SourceConnector {
    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQSourceConnector.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final String VERSION = "1.8.11";

    private Map<String, String> settings;
    private RabbitMQSourceConnectorConfig config;

    @Override
    public String version() {
        return VERSION;
    }

    @Override
    public void start(Map<String, String> settings) {
        config = new RabbitMQSourceConnectorConfig(settings);
        this.settings = new HashMap<>(settings);
        LOG.info("Starting {}", getClass().getSimpleName());
    }

    @Override
    public Class<? extends Task> taskClass() {
        return RabbitMQSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        if (RabbitMQSourceConnectorConfig.CONSUMER_MODE_SHARED.equals(config.consumerMode)) {
            List<Map<String, String>> result = new ArrayList<>();
            for (int i = 0; i < maxTasks; i++) {
                result.add(new HashMap<>(settings));
            }
            return result;
        }
        List<List<String>> groupedQueues = splitQueues(maxTasks);
        LOG.info("Splitting {} queues across {} task(s) ({}={})", config.queues.size(), groupedQueues.size(),
            RabbitMQSourceConnectorConfig.MAX_QUEUES_PER_TASK_CONF, config.maxQueuesPerTask);
        Map<String, String> fullMap = config.queueTopicMap;
        List<Map<String, String>> taskConfigs = new ArrayList<>(groupedQueues.size());
        int taskIndex = 0;
        for (List<String> chunk : groupedQueues) {
            Map<String, String> taskProperties = new HashMap<>(settings);
            taskProperties.put(RabbitMQSourceConnectorConfig.QUEUE_CONF, String.join(",", chunk));
            if (!fullMap.isEmpty()) {
                Map<String, String> taskMap = new LinkedHashMap<>();
                for (String queue : chunk) {
                    if (fullMap.containsKey(queue)) {
                        taskMap.put(queue, fullMap.get(queue));
                    }
                }
                if (taskMap.isEmpty()) {
                    taskProperties.remove(RabbitMQSourceConnectorConfig.QUEUE_TOPIC_MAP_CONF);
                } else {
                    taskProperties.put(RabbitMQSourceConnectorConfig.QUEUE_TOPIC_MAP_CONF,
                        OBJECT_MAPPER.valueToTree(taskMap).toString());
                }
            }
            LOG.info("Task {}: {} queue(s) -> {}", taskIndex++, chunk.size(), chunk);
            taskConfigs.add(taskProperties);
        }
        return taskConfigs;
    }

    List<List<String>> splitQueues(int maxTasks) {
        if (config.queues.isEmpty()) {
            return Collections.emptyList();
        }
        int actual = Math.max(1, Math.min(maxTasks, config.queues.size()));
        return chunks(config.queues, actual).stream()
            .filter(chunk -> !chunk.isEmpty())
            .collect(Collectors.toList());
    }

    static <T> List<List<T>> chunks(List<T> items, int numChunks) {
        List<List<T>> buckets = new ArrayList<>(numChunks);
        for (int i = 0; i < numChunks; i++) {
            buckets.add(new ArrayList<>());
        }
        for (int i = 0; i < items.size(); i++) {
            buckets.get(i % numChunks).add(items.get(i));
        }
        return buckets;
    }

    @Override
    public void stop() {
        LOG.info("Shutting down {}", getClass().getSimpleName());
    }

    @Override
    public ConfigDef config() {
        return RabbitMQSourceConnectorConfig.config();
    }

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        return new Config(config().validate(connectorConfigs));
    }
}
