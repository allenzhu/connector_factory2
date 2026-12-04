package io.automq.connect.jms;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.kafka.connect.connector.Connector;
import org.junit.jupiter.api.Test;

import java.util.ServiceLoader;

class JmsSourceConnectorTest {
    @Test
    void exposesMigratedConnectorContract() {
        JmsSourceConnector connector = new JmsSourceConnector();

        assertEquals("13.0.12", connector.version());
        assertSame(JmsSourceTask.class, connector.taskClass());
        assertTrue(
                connector.config().names().contains(
                        JmsSourceConnectorConfig.INITIAL_CONTEXT_FACTORY_CLASS_CONFIG));
    }

    @Test
    void isDiscoverableWithKafkaServiceLoader() {
        boolean discovered =
                ServiceLoader.load(Connector.class).stream()
                        .map(ServiceLoader.Provider::type)
                        .anyMatch(JmsSourceConnector.class::equals);

        assertTrue(discovered, "migrated connector must be available to service_load discovery");
    }

    @Test
    void stopIsSafeBeforeTaskInitializationCompletes() {
        assertDoesNotThrow(() -> new JmsSourceTask().stop());
    }
}
