import io.automq.connect.jms.JmsSourceConnector;
import io.automq.connect.jms.JmsSourceTask;

import org.apache.kafka.connect.connector.Connector;

import java.util.ServiceLoader;

public final class DynamicLoadingSmoke {
    private DynamicLoadingSmoke() {}

    public static void main(String[] args) throws Exception {
        Connector connector =
                ServiceLoader.load(Connector.class).stream()
                        .filter(provider -> provider.type().equals(JmsSourceConnector.class))
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("migrated connector provider missing"))
                        .get();

        if (!"13.0.12".equals(connector.version())) {
            throw new AssertionError("unexpected connector version: " + connector.version());
        }
        if (!JmsSourceTask.class.equals(connector.taskClass())) {
            throw new AssertionError("unexpected task class: " + connector.taskClass());
        }
        if (!connector.config().names().contains("java.naming.factory.initial")) {
            throw new AssertionError("migrated connector ConfigDef is incomplete");
        }
        try {
            Class.forName("io.confluent.connect.jms.JmsSourceConnector");
            throw new AssertionError("legacy connector entrypoint must not be present");
        } catch (ClassNotFoundException expected) {
            // The migration intentionally exposes only the io.automq entrypoint.
        }

        System.out.println(
                "Loaded "
                        + connector.getClass().getName()
                        + " via ServiceLoader; task="
                        + connector.taskClass().getName()
                        + "; version="
                        + connector.version());
    }
}
