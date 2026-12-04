import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.jar.JarFile;

/** Uses only ZIP libraries and the Kafka 3.9.1 / SLF4J worker-provided boundary. */
public class DistributionLoadCheck {
    @SuppressWarnings({"rawtypes", "unchecked"})
    public static void main(String[] arguments) throws Exception {
        List<URL> pluginUrls = new ArrayList<>();
        List<URL> workerUrls = new ArrayList<>();
        for (String line : Files.readAllLines(Path.of(arguments[0]))) {
            pluginUrls.add(Path.of(line).toUri().toURL());
        }
        for (String line : Files.readAllLines(Path.of(arguments[1]))) {
            workerUrls.add(Path.of(line).toUri().toURL());
        }
        try (URLClassLoader worker = new URLClassLoader(workerUrls.toArray(URL[]::new),
                ClassLoader.getPlatformClassLoader());
                URLClassLoader plugin = new URLClassLoader(pluginUrls.toArray(URL[]::new), worker)) {
            Thread.currentThread().setContextClassLoader(plugin);
            int loaded = 0;
            for (URL url : pluginUrls) {
                try (JarFile jar = new JarFile(Path.of(url.toURI()).toFile())) {
                    for (var entry : jar.stream().filter(item -> item.getName().startsWith("io/automq/") &&
                            item.getName().endsWith(".class")).toList()) {
                        Class<?> type = Class.forName(entry.getName().replace('/', '.')
                                .replaceFirst("\\.class$", ""), true, plugin);
                        type.getDeclaredMethods();
                        type.getDeclaredFields();
                        type.getDeclaredConstructors();
                        loaded++;
                    }
                }
            }
            require(loaded >= 15, "source class closure");
            Class<?> connectorBase = Class.forName("org.apache.kafka.connect.connector.Connector", true, worker);
            Object connector = null;
            for (Object discovered : ServiceLoader.load(connectorBase, plugin)) {
                if (discovered.getClass().getName().equals("io.automq.connect.pinecone.PineconeSinkConnector")) {
                    connector = discovered;
                }
            }
            require(connector != null, "Connector provider");
            require(connectorBase.isInstance(connector), "worker Connector boundary");
            require("1.1.1".equals(connector.getClass().getMethod("version").invoke(connector)), "Connector version");
            Class<?> task = (Class<?>) connector.getClass().getMethod("taskClass").invoke(connector);
            require(task.getName().equals("io.automq.connect.pinecone.PineconeSinkTask"), "Task entry");
            Object taskInstance = task.getConstructor().newInstance();
            require("1.1.1".equals(task.getMethod("version").invoke(taskInstance)), "Task version");
            try {
                Class.forName("io.confluent.connect.pinecone.PineconeSinkConnector", false, plugin);
                throw new AssertionError("legacy Connector exists");
            } catch (ClassNotFoundException expected) {
                System.out.println("PASS legacy Connector absent");
            }
            Class<?> providerApi = Class.forName("io.automq.connect.formatter.api.FormatterProvider", true, plugin);
            Object provider = ServiceLoader.load((Class) providerApi, plugin).findFirst().orElseThrow();
            require(provider.getClass().getName().equals("io.automq.connect.formatter.json.JsonFormatterProvider"),
                    "formatter provider");
            Object formatter = provider.getClass().getMethod("create", Map.class).invoke(provider, Map.of());
            Class<?> schema = Class.forName("org.apache.kafka.connect.data.Schema", true, worker);
            byte[] bytes = (byte[]) formatter.getClass().getMethod("formatValue", String.class, schema, Object.class)
                    .invoke(formatter, "fixture", null, Map.of("text", "sample"));
            require(new String(bytes, StandardCharsets.UTF_8).contains("sample"), "formatter runtime serialization");
            Class<?> credentialApi = Class.forName("com.azure.core.credential.KeyCredential", true, plugin);
            Object credential = Class.forName("com.azure.core.credential.AzureKeyCredential", true, plugin)
                    .getConstructor(String.class).newInstance("fixture-only");
            Class<?> builderType = Class.forName("com.azure.ai.openai.OpenAIClientBuilder", true, plugin);
            Object builder = builderType.getConstructor().newInstance();
            builderType.getMethod("credential", credentialApi).invoke(builder, credential);
            builderType.getMethod("endpoint", String.class).invoke(builder, "https://fixture.invalid");
            Object client = builderType.getMethod("buildClient").invoke(builder);
            require(client != null, "Azure client dependency linkage");
            Class<?> pineconeConfig = Class.forName("io.pinecone.configs.PineconeConfig", true, plugin);
            Object configuration = pineconeConfig.getConstructor(String.class, String.class)
                    .newInstance("fixture-only", "confluent");
            pineconeConfig.getMethod("setHost", String.class).invoke(configuration, "https://fixture.invalid");
            Class<?> connectionType = Class.forName("io.pinecone.configs.PineconeConnection", true, plugin);
            Object connection = connectionType.getConstructor(pineconeConfig).newInstance(configuration);
            try {
                require(connectionType.getMethod("getBlockingStub").invoke(connection) != null,
                        "Pinecone gRPC dependency linkage");
            } finally {
                connectionType.getMethod("close").invoke(connection);
            }
            System.out.println("PASS source class closure: " + loaded + " classes");
            System.out.println("PASS dynamic loading and SDK builders; no external requests executed");
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
        System.out.println("PASS " + message);
    }
}
