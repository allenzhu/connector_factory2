package io.automq.connect.rabbitmq.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

class RabbitMQSinkConnectorConfigTest {
    @Test
    void rejectsZeroBatchSize() {
        Map<String, Object> values = requiredSettings();
        values.put(RabbitMQSinkConnectorConfig.PUBLISH_MAX_BATCH_SIZE_CONFIG, 0);

        assertThrows(ConfigException.class, () -> new RabbitMQSinkConnectorConfig(values));
    }

    @Test
    void zeroRetriesAttemptsPublishOnce() {
        RabbitMQSinkConnectorConfig config = new RabbitMQSinkConnectorConfig(requiredSettings());
        AtomicInteger attempts = new AtomicInteger();
        IOException failure = new IOException("expected test failure");

        ConnectException thrown = assertThrows(ConnectException.class, () ->
            RabbitMQSinkTask.retryPolicy(config.retries()).call("publish", () -> {
                attempts.incrementAndGet();
                throw failure;
            }));

        assertEquals(1, attempts.get());
        assertSame(failure, thrown.getCause());
    }

    @Test
    void positiveRetryCountRetriesMatchingFailure() {
        AtomicInteger attempts = new AtomicInteger();

        String result = RabbitMQSinkTask.retryPolicy(1).call("publish", () -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IOException("retry once");
            }
            return "published";
        });

        assertEquals("published", result);
        assertEquals(2, attempts.get());
    }

    private static Map<String, Object> requiredSettings() {
        Map<String, Object> values = new HashMap<>();
        values.put(RabbitMQSinkConnectorConfig.DESTINATION_EXCHANGE_CONFIG, "events");
        values.put(RabbitMQSinkConnectorConfig.MESSAGE_ROUTING_KEY_CONFIG, "events.key");
        values.put(RabbitMQSinkConnectorConfig.DELIVERY_MODE_CONFIG, DeliveryMode.PERSISTENT.name());
        values.put(RabbitMQSinkConnectorConfig.PUBLISH_RETRIES_CONFIG, 0);
        return values;
    }
}
