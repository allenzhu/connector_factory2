import io.automq.connect.formatter.api.FormatterProvider;
import java.util.ServiceLoader;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Connector;

class PluginLoadingProbe {
    public static void main(String[] args) {
        Connector connector = ServiceLoader.load(Connector.class).stream()
            .filter(provider -> provider.type().getName().equals("io.automq.connect.pinecone.PineconeSinkConnector"))
            .findFirst()
            .orElseThrow()
            .get();
        require(connector.version().equals("1.1.1"), "Expected connector version 1.1.1");
        require(connector.taskClass().getName().equals("io.automq.connect.pinecone.PineconeSinkTask"),
            "Expected migrated task class");
        require(ServiceLoader.load(FormatterProvider.class).stream()
                .anyMatch(provider -> provider.type().getName()
                    .equals("io.automq.connect.formatter.json.JsonFormatterProvider")),
            "Expected JSON formatter provider");
        var validator = connector.config().configKeys().get("pinecone.endpoint").validator;
        validator.ensureValid("pinecone.endpoint", "https://pinecone.example");
        try {
            validator.ensureValid("pinecone.endpoint", "pinecone.example");
            throw new AssertionError("Expected ConfigException for an endpoint without a scheme");
        } catch (ConfigException expected) {
            require(expected.getMessage().contains("URI scheme"), "Expected scheme validation error");
        }
        System.out.println("PASS connector SPI, task class, version, formatter SPI and endpoint validation");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
