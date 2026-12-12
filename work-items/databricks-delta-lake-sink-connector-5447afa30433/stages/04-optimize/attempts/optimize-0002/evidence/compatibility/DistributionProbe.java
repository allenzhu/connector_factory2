import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.runtime.isolation.Plugins;
import org.apache.kafka.connect.sink.SinkConnector;
import org.apache.kafka.connect.sink.SinkRecord;

public final class DistributionProbe {
    private static final String ENTRY =
            "io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkConnector";
    private static final String TASK =
            "io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkTask";

    public static void main(String[] args) throws Exception {
        require(AppInfoParser.getVersion().equals("3.9.1"), "Apache Kafka runtime version mismatch");
        Plugins plugins = new Plugins(Map.of(
                "plugin.path", args[0],
                "plugin.discovery", "service_load"));
        var discovered = plugins.sinkConnectors().stream()
                .filter(candidate -> candidate.className().equals(ENTRY))
                .findFirst()
                .orElseThrow();
        var loader = discovered.loader();
        require(loader != SinkConnector.class.getClassLoader(), "Expected a Connect plugin loader");
        require(discovered.version().equals("1.1.0"), "Discovery returned an unexpected version");
        require(ServiceLoader.load(SinkConnector.class, loader).stream()
                .anyMatch(provider -> provider.type().getName().equals(ENTRY)), "Missing service provider");
        require(plugins.sinkConnectors().stream()
                .noneMatch(candidate -> candidate.className().equals(
                        "io.confluent.connect.databricks.deltalake.DatabricksDeltaLakeSinkConnector")),
                "Discovered the legacy class name");

        var connector = plugins.newConnector(ENTRY);
        try (var ignored = plugins.withClassLoader(loader)) {
            require(connector.getClass().getClassLoader() == loader, "Connector loader mismatch");
            var config = new HashMap<>(Map.of(
                    "name", "distribution-probe",
                    "topics", "distribution-probe",
                    "delta.lake.host.name", "probe.cloud.databricks.com",
                    "delta.lake.http.path", "/sql/1.0/warehouses/probe",
                    "delta.lake.token", "synthetic-disabled-network",
                    "staging.bucket.name", "distribution-probe",
                    "staging.s3.access.key.id", "synthetic",
                    "staging.s3.secret.access.key", "synthetic-disabled-network"));
            var invalid = new HashMap<>(config);
            invalid.put("delta.lake.host.name", "invalid.example");
            invalid.put("delta.lake.http.path", "bad-path");
            require(invalidKey(connector.validate(invalid).configValues(), "delta.lake.host.name"),
                    "Hostname validator failed to reject invalid input");
            require(invalidKey(connector.validate(invalid).configValues(), "delta.lake.http.path"),
                    "HTTP path validator failed to reject invalid input");
            require(connector.validate(config).configValues().stream()
                    .allMatch(value -> value.errorMessages().isEmpty()), "Synthetic configuration rejected");

            connector.start(config);
            try {
                require(connector.taskConfigs(2).size() == 2, "Connector returned incorrect task count");
                Task task = plugins.newTask(connector.taskClass());
                require(task.getClass().getName().equals(TASK), "Task name mismatch");
                require(task.getClass().getClassLoader() == loader, "Task loader mismatch");
                require(task.version().equals("1.1.0"), "Task version mismatch");
                for (String key : new String[] {"partitioner.class", "format.class", "storage.class"}) {
                    String configured = config.get(key);
                    require(configured != null && configured.startsWith("io.automq."),
                            "Unmigrated configured class: " + key);
                    var resolved = Class.forName(configured, true, loader);
                    require(resolved.getClassLoader() == loader, "Configured class loader mismatch");
                    System.out.println(key + "=" + resolved.getName());
                }
                verifyDefaultPartitioner(config, loader);
                require(ServiceLoader.load(java.sql.Driver.class, loader).stream()
                        .anyMatch(provider -> provider.type().getName().equals("com.databricks.client.jdbc.Driver")),
                        "Databricks JDBC service provider missing");
                try (var stream = loader.getResourceAsStream(
                        "io/automq/connect/databricks/deltalake/version.properties")) {
                    require(stream != null, "Version resource missing");
                    var properties = new Properties();
                    properties.load(stream);
                    require("1.1.0".equals(properties.getProperty("version")), "Version resource mismatch");
                }
                ActivationProbe.exercise(loader);
                System.out.println("Apache Kafka version: " + AppInfoParser.getVersion());
                System.out.println("Connector: " + discovered.className() + "@" + discovered.version());
                System.out.println("Task: " + task.getClass().getName() + "@" + task.version());
                System.out.println("Loader: " + loader);
                System.out.println("Direct ServiceLoader, positive/negative validation, task factory,"
                        + " JDBC provider and version resource passed");
                System.out.println("Task was instantiated without contacting a warehouse or S3.");
            } finally {
                connector.stop();
            }
        }
    }

    private static void verifyDefaultPartitioner(Map<String, String> config, ClassLoader loader) throws Exception {
        String s3Package = "io.automq.connect.s3.shaded.";
        var configType = Class.forName(s3Package + "S3SinkConnectorConfig", true, loader);
        var taskType = Class.forName(s3Package + "S3SinkTask", true, loader);
        var s3Config = configType.getConstructor(Map.class).newInstance(config);
        var createPartitioner = taskType.getDeclaredMethod("newPartitioner", configType);
        createPartitioner.setAccessible(true);
        var partitioner = createPartitioner.invoke(taskType.getConstructor().newInstance(), s3Config);
        require(partitioner.getClass().getName().equals(config.get("partitioner.class")),
                "The default branch returned an unexpected partitioner");
        require(partitioner.getClass().getClassLoader() == loader, "Partitioner loader mismatch");
        var record = new SinkRecord("distribution-probe", 1, null, null, null, "value", 0);
        var encoded = partitioner.getClass().getMethod("encodePartition", SinkRecord.class)
                .invoke(partitioner, record);
        require("partition=1".equals(encoded), "The default partitioner did not encode Kafka partition 1");
        System.out.println("Configured default partitioner instantiated inside Connect PluginClassLoader: " + encoded);
    }

    private static boolean invalidKey(Iterable<ConfigValue> values, String key) {
        for (ConfigValue value : values) {
            if (value.name().equals(key) && !value.errorMessages().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static void require(boolean condition, String reason) {
        if (!condition) {
            throw new AssertionError(reason);
        }
    }
}
