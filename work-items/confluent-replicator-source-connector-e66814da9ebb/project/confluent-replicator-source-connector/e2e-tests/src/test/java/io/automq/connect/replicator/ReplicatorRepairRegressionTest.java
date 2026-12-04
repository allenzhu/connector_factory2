package io.automq.connect.replicator;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.Test;

final class ReplicatorRepairRegressionTest {
    @Test
    void plansDestinationTopicsWithEverySourcePartition() {
        ReplicatorSourceConnectorConfig config = new ReplicatorSourceConnectorConfig(Map.of(
            "src.kafka.bootstrap.servers", "source:9092",
            "dest.kafka.bootstrap.servers", "destination:9092",
            "topic.whitelist", "source.orders,source.batch",
            "topic.rename.format", "replica.${topic}"
        ));

        Map<String, Integer> requiredPartitions = ReplicatorSourceConnector.requiredDestinationPartitions(
            config,
            List.of(
                new TopicPartition("source.orders", 0),
                new TopicPartition("source.orders", 1),
                new TopicPartition("source.batch", 0)
            )
        );

        assertEquals(Map.of("replica.source.orders", 2, "replica.source.batch", 1),
            requiredPartitions);
    }

    @Test
    void resumesAfterTheLastOffsetCommittedByKafkaConnect() {
        TopicPartition sourcePartition = new TopicPartition("source.orders", 1);
        MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(sourcePartition));

        ReplicatorSourceTask.restoreConnectOffsets(
            consumer,
            List.of(sourcePartition),
            new FixedOffsetStorageReader(Map.of("offset", 17L))
        );

        assertEquals(18L, consumer.position(sourcePartition));
    }

    private static final class FixedOffsetStorageReader implements OffsetStorageReader {
        private final Map<String, Object> offset;

        private FixedOffsetStorageReader(Map<String, Object> offset) {
            this.offset = offset;
        }

        @Override
        public <T> Map<String, Object> offset(Map<String, T> partition) {
            return offset;
        }

        @Override
        public <T> Map<Map<String, T>, Map<String, Object>> offsets(
            Collection<Map<String, T>> partitions) {
            throw new UnsupportedOperationException("The task reads offsets one partition at a time");
        }
    }
}
