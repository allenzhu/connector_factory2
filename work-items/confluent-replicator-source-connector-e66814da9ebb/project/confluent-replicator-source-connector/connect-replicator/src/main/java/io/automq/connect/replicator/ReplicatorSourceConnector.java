package io.automq.connect.replicator;

import io.automq.connect.replicator.util.Version;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ReplicatorSourceConnector extends SourceConnector {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicatorSourceConnector.class);
    private Map<String, String> props = Collections.emptyMap();
    private ReplicatorSourceConnectorConfig config;

    @Override
    public void start(Map<String, String> props) {
        this.props = new HashMap<>(props);
        this.config = new ReplicatorSourceConnectorConfig(props);
        LOG.info("Starting source replication connector {}", props.getOrDefault("name", "replicator"));
    }

    @Override
    public Class<? extends Task> taskClass() {
        return ReplicatorSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        if (config == null) {
            throw new IllegalStateException("Connector has not been started");
        }
        int taskCount = Math.max(1, Math.min(maxTasks, config.taskCount()));
        PartitionDiscovery discovery = discoverPartitions();
        List<TopicPartition> partitions = discovery.partitions();
        if (discovery.metadataAvailable()) {
            synchronizeDestinationTopics(partitions);
        }
        List<List<TopicPartition>> buckets = new ArrayList<>();
        for (int i = 0; i < taskCount; i++) {
            buckets.add(new ArrayList<>());
        }
        for (int i = 0; i < partitions.size(); i++) {
            buckets.get(i % taskCount).add(partitions.get(i));
        }
        List<Map<String, String>> result = new ArrayList<>();
        for (int i = 0; i < taskCount; i++) {
            Map<String, String> task = new HashMap<>(props);
            task.put(ReplicatorSourceTaskConfig.TASK_ID, Integer.toString(i));
            task.put(ReplicatorSourceTaskConfig.ASSIGNED_PARTITIONS, encode(buckets.get(i)));
            result.add(task);
        }
        return result;
    }

    private PartitionDiscovery discoverPartitions() {
        Set<String> topics = config.topics();
        if (topics.isEmpty()) {
            return new PartitionDiscovery(Collections.emptyList(), true);
        }
        Properties properties = new Properties();
        properties.put("bootstrap.servers", config.sourceBootstrapServers());
        properties.put("request.timeout.ms", "1000");
        properties.put("default.api.timeout.ms", "1000");
        try (Admin admin = AdminClient.create(properties)) {
            Map<String, TopicDescription> metadata =
                admin.describeTopics(topics).allTopicNames().get();
            List<TopicPartition> partitions = new ArrayList<>();
            for (String topic : topics) {
                if (!config.selected(topic)) {
                    continue;
                }
                TopicDescription description = metadata.get(topic);
                if (description != null) {
                    description.partitions().stream()
                        .map(info -> new TopicPartition(topic, info.partition()))
                        .forEach(partitions::add);
                }
            }
            return new PartitionDiscovery(partitions, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Unable to discover source topic partitions", e);
            return new PartitionDiscovery(fallbackPartitions(topics), false);
        } catch (ExecutionException | RuntimeException e) {
            LOG.warn("Unable to discover source topic partitions", e);
            return new PartitionDiscovery(fallbackPartitions(topics), false);
        }
    }

    private void synchronizeDestinationTopics(List<TopicPartition> sourcePartitions) {
        Map<String, Integer> requiredPartitions = requiredDestinationPartitions(config, sourcePartitions);
        if (requiredPartitions.isEmpty()) {
            return;
        }

        Properties properties = new Properties();
        properties.put("bootstrap.servers", config.destinationBootstrapServers());
        properties.put("request.timeout.ms", "10000");
        properties.put("default.api.timeout.ms", "10000");
        try (Admin admin = AdminClient.create(properties)) {
            synchronizeDestinationTopics(admin, requiredPartitions);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while synchronizing destination topics", e);
        } catch (ExecutionException | RuntimeException e) {
            throw new ConnectException("Unable to synchronize destination topics", e);
        }
    }

    private void synchronizeDestinationTopics(Admin admin, Map<String, Integer> requiredPartitions)
        throws InterruptedException, ExecutionException {
        Set<String> existingTopics = admin.listTopics().names().get();
        List<NewTopic> topicsToCreate = new ArrayList<>();
        for (Map.Entry<String, Integer> requirement : requiredPartitions.entrySet()) {
            if (!existingTopics.contains(requirement.getKey()) && config.topicAutoCreate()) {
                int partitionCount = config.preservePartitions() ? requirement.getValue() : 1;
                topicsToCreate.add(new NewTopic(requirement.getKey(),
                    Optional.of(partitionCount), Optional.empty()));
            }
        }
        createTopics(admin, topicsToCreate);

        Set<String> topicsToDescribe = new LinkedHashSet<>();
        for (String topic : requiredPartitions.keySet()) {
            if (existingTopics.contains(topic) || config.topicAutoCreate()) {
                topicsToDescribe.add(topic);
            }
        }
        if (topicsToDescribe.isEmpty()) {
            return;
        }

        Map<String, TopicDescription> descriptions =
            admin.describeTopics(topicsToDescribe).allTopicNames().get();
        Map<String, NewPartitions> partitionsToCreate = new LinkedHashMap<>();
        if (config.preservePartitions()) {
            for (Map.Entry<String, Integer> requirement : requiredPartitions.entrySet()) {
                TopicDescription description = descriptions.get(requirement.getKey());
                if (description != null && description.partitions().size() < requirement.getValue()) {
                    partitionsToCreate.put(requirement.getKey(),
                        NewPartitions.increaseTo(requirement.getValue()));
                }
            }
        }
        createPartitions(admin, partitionsToCreate);

        if (!partitionsToCreate.isEmpty()) {
            descriptions = admin.describeTopics(topicsToDescribe).allTopicNames().get();
        }
        for (Map.Entry<String, Integer> requirement : requiredPartitions.entrySet()) {
            TopicDescription description = descriptions.get(requirement.getKey());
            if (description == null) {
                continue;
            }
            if (config.preservePartitions()
                && description.partitions().size() < requirement.getValue()) {
                throw new ConnectException("Destination topic has fewer partitions than its source: "
                    + requirement.getKey());
            }
        }
    }

    private static void createTopics(Admin admin, Collection<NewTopic> topics)
        throws InterruptedException, ExecutionException {
        if (topics.isEmpty()) {
            return;
        }
        for (Map.Entry<String, org.apache.kafka.common.KafkaFuture<Void>> creation
            : admin.createTopics(topics).values().entrySet()) {
            try {
                creation.getValue().get();
                LOG.info("Created destination topic {}", creation.getKey());
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw e;
                }
                LOG.info("Destination topic {} was created concurrently", creation.getKey());
            }
        }
    }

    private static void createPartitions(Admin admin, Map<String, NewPartitions> partitions)
        throws InterruptedException, ExecutionException {
        if (partitions.isEmpty()) {
            return;
        }
        for (Map.Entry<String, org.apache.kafka.common.KafkaFuture<Void>> creation
            : admin.createPartitions(partitions).values().entrySet()) {
            try {
                creation.getValue().get();
                LOG.info("Expanded destination topic {}", creation.getKey());
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof InvalidPartitionsException)) {
                    throw e;
                }
                LOG.info("Destination topic {} was expanded concurrently", creation.getKey());
            }
        }
    }

    static Map<String, Integer> requiredDestinationPartitions(ReplicatorSourceConnectorConfig config,
                                                               List<TopicPartition> sourcePartitions) {
        Map<String, Integer> requiredPartitions = new LinkedHashMap<>();
        for (TopicPartition sourcePartition : sourcePartitions) {
            String destinationTopic = config.destinationTopic(sourcePartition.topic());
            requiredPartitions.merge(destinationTopic, sourcePartition.partition() + 1, Math::max);
        }
        return requiredPartitions;
    }

    private record PartitionDiscovery(List<TopicPartition> partitions, boolean metadataAvailable) {}

    private List<TopicPartition> fallbackPartitions(Set<String> topics) {
        List<TopicPartition> fallback = new ArrayList<>();
        for (String topic : topics) {
            if (config.selected(topic)) {
                fallback.add(new TopicPartition(topic, 0));
            }
        }
        return fallback;
    }

    private static String encode(List<TopicPartition> partitions) {
        StringBuilder encoded = new StringBuilder();
        for (TopicPartition partition : partitions) {
            if (encoded.length() > 0) {
                encoded.append(',');
            }
            encoded.append(partition.topic()).append(':').append(partition.partition());
        }
        return encoded.toString();
    }

    @Override
    public void stop() {
        LOG.info("Stopping source replication connector");
        props = Collections.emptyMap();
        config = null;
    }

    @Override
    public ConfigDef config() {
        return ReplicatorSourceConnectorConfig.CONFIG_DEF;
    }

    @Override
    public String version() {
        return Version.getVersion();
    }
}
