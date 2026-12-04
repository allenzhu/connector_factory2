package io.automq.replicator.baseline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.automq.connect.replicator.ReplicatorSourceConnector;
import io.automq.connect.replicator.ReplicatorSourceTask;
import io.automq.connect.replicator.util.ByteArrayConverter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

final class ReplicatorBaselineTest {
    @Test
    void connectorEntryPointAndTaskAssignmentRemainAvailable() {
        ReplicatorSourceConnector connector = new ReplicatorSourceConnector();
        Map<String, String> properties = new HashMap<>();
        properties.put("src.kafka.bootstrap.servers", "127.0.0.1:1");
        properties.put("dest.kafka.bootstrap.servers", "127.0.0.1:1");
        properties.put("topic.whitelist", "source.orders");
        properties.put("tasks.max", "2");
        properties.put("topic.rename.format", "replica.${topic}");
        properties.put("provenance.header.enable", "true");
        connector.start(properties);
        try {
            assertEquals(ReplicatorSourceTask.class, connector.taskClass());
            List<Map<String, String>> tasks = connector.taskConfigs(2);
            assertEquals(2, tasks.size());
            assertEquals("0", tasks.get(0).get("task.id"));
            assertEquals("1", tasks.get(1).get("task.id"));
        } finally {
            connector.stop();
        }
    }

    @Test
    void byteArrayConverterPreservesPayloads() {
        ByteArrayConverter converter = new ByteArrayConverter();
        byte[] payload = new byte[]{1, 2, 3};
        SourceRecord record = new SourceRecord(Map.of("topic", "source.orders"),
            Map.of("offset", 0L), "replica.source.orders", 0, null, payload, null, payload);
        assertTrue(record.value() instanceof byte[]);
        assertEquals(3, ((byte[]) record.value()).length);
        assertEquals(3, ((byte[]) converter.toConnectData("source.orders", payload).value()).length);
        converter.close();
    }
}
