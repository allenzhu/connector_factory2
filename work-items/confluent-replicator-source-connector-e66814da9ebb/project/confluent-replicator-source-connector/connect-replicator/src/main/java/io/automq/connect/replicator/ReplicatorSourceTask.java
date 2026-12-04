package io.automq.connect.replicator;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ReplicatorSourceTask extends SourceTask {
    public static final String REPLICATOR_ID_HEADER = "__replicator_id";
    private static final Logger LOG = LoggerFactory.getLogger(ReplicatorSourceTask.class);
    private Consumer<byte[], byte[]> consumer;
    private ReplicatorSourceTaskConfig config;

    @Override
    public void start(Map<String, String> props) {
        config = new ReplicatorSourceTaskConfig(props);
        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.sourceBootstrapServers());
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.offsetReset());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "automq-replicator-" + config.taskId());
        consumer = new KafkaConsumer<>(consumerProperties);
        List<TopicPartition> assignments = parseAssignments(config.assignments());
        if (!assignments.isEmpty()) {
            consumer.assign(assignments);
            if (config.useConnectOffsets()) {
                if (context == null || context.offsetStorageReader() == null) {
                    throw new ConnectException("Kafka Connect offset storage is unavailable");
                }
                restoreConnectOffsets(consumer, assignments, context.offsetStorageReader());
            }
        }
        LOG.info("Started replication task {} with {} assignments", config.taskId(), assignments.size());
    }

    @Override
    public List<SourceRecord> poll() {
        if (consumer == null) {
            return null;
        }
        ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(config.pollTimeoutMs()));
        if (records.isEmpty()) {
            return null;
        }
        List<SourceRecord> result = new ArrayList<>(records.count());
        for (ConsumerRecord<byte[], byte[]> record : records) {
            Map<String, Object> sourcePartition = new HashMap<>();
            sourcePartition.put("topic", record.topic());
            sourcePartition.put("partition", record.partition());
            Map<String, Object> sourceOffset = new HashMap<>();
            sourceOffset.put("offset", record.offset());
            ConnectHeaders headers = new ConnectHeaders();
            for (Header header : record.headers()) {
                headers.addBytes(header.key(), header.value());
            }
            if (config.provenanceEnabled()
                && headers.lastWithName(REPLICATOR_ID_HEADER) == null) {
                String provenance = record.topic() + "," + record.partition() + "," + record.offset();
                headers.addBytes(REPLICATOR_ID_HEADER, provenance.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            Integer destinationPartition = config.preservePartitions() ? record.partition() : null;
            result.add(new SourceRecord(sourcePartition, sourceOffset,
                config.destinationTopic(record.topic()), destinationPartition,
                org.apache.kafka.connect.data.Schema.BYTES_SCHEMA, record.key(),
                org.apache.kafka.connect.data.Schema.BYTES_SCHEMA, record.value(),
                record.timestamp(), headers));
        }
        return result;
    }

    static void restoreConnectOffsets(Consumer<byte[], byte[]> consumer,
        List<TopicPartition> assignments,
        OffsetStorageReader offsetStorageReader) {
        for (TopicPartition assignment : assignments) {
            Map<String, Object> storedOffset = offsetStorageReader.offset(sourcePartition(assignment));
            if (storedOffset == null) {
                continue;
            }
            Object rawOffset = storedOffset.get("offset");
            if (!(rawOffset instanceof Number)) {
                throw new ConnectException("Invalid stored offset for source partition " + assignment);
            }
            long offset = ((Number) rawOffset).longValue();
            if (offset < 0 || offset == Long.MAX_VALUE) {
                throw new ConnectException("Invalid stored offset for source partition " + assignment);
            }
            consumer.seek(assignment, offset + 1);
            LOG.info("Restored source partition {} after committed offset {}", assignment, offset);
        }
    }

    private static Map<String, Object> sourcePartition(TopicPartition assignment) {
        Map<String, Object> sourcePartition = new HashMap<>();
        sourcePartition.put("topic", assignment.topic());
        sourcePartition.put("partition", assignment.partition());
        return sourcePartition;
    }

    private static List<TopicPartition> parseAssignments(String encoded) {
        List<TopicPartition> result = new ArrayList<>();
        if (encoded == null || encoded.isBlank()) {
            return result;
        }
        for (String token : encoded.split(",")) {
            int separator = token.lastIndexOf(':');
            if (separator <= 0 || separator == token.length() - 1) {
                continue;
            }
            try {
                result.add(new TopicPartition(token.substring(0, separator),
                    Integer.parseInt(token.substring(separator + 1))));
            } catch (NumberFormatException e) {
                LOG.warn("Ignoring malformed topic partition assignment {}", token, e);
            }
        }
        return result;
    }

    @Override
    public void stop() {
        if (consumer != null) {
            consumer.wakeup();
            consumer.close(Duration.ofSeconds(5));
            consumer = null;
        }
    }

    @Override
    public String version() {
        return io.automq.connect.replicator.util.Version.getVersion();
    }
}
