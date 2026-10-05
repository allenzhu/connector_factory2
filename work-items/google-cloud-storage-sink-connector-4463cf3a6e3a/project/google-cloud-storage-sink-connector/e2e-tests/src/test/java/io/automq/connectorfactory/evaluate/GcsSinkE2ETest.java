package io.automq.connectorfactory.evaluate;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class GcsSinkE2ETest {
    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS = "io.automq.connect.gcs.GcsSinkConnector";
    private static final String STORAGE_CLASS = "io.automq.connectorfactory.evaluate.EmulatorGcsStorage";
    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";
    private static final String BUCKET = "evaluate-bucket";
    private static final String PROJECT = "evaluate-project";
    private static final String FAKE_GCS_IMAGE = "fsouza/fake-gcs-server:1.52.3";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(70);
    private static final String ADAPTER_SOURCE = """
            package io.automq.connectorfactory.evaluate;

            import com.google.cloud.NoCredentials;
            import com.google.cloud.storage.Storage;
            import com.google.cloud.storage.StorageOptions;
            import io.automq.connect.gcs.GcsSinkConnectorConfig;
            import io.automq.connect.gcs.storage.GcsStorage;

            public final class EmulatorGcsStorage extends GcsStorage {
                public EmulatorGcsStorage(GcsSinkConnectorConfig config, String url) {
                    super(config, url, config.getBucketName(), client());
                }

                private static Storage client() {
                    String endpoint = System.getenv("GCS_EMULATOR_ENDPOINT");
                    if (endpoint == null || endpoint.isBlank()) {
                        throw new IllegalStateException("GCS_EMULATOR_ENDPOINT is required");
                    }
                    StorageOptions.Builder builder = StorageOptions.newBuilder();
                    builder.setHost(endpoint);
                    builder.setProjectId("evaluate-project");
                    builder.setCredentials(NoCredentials.getInstance());
                    return builder.build().getService();
                }
            }
            """;

    private final List<String> cleanupEvents = new ArrayList<>();
    private HttpClient http = newHttpClient();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> fakeGcs;
    private GenericContainer<?> connect;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String gcsBaseUrl;
    private String lastRestFailure;

    @BeforeAll
    void startEnvironment() throws Exception {
        String profile = requiredProperty("connector.runtime.profile");
        assertEquals("rewritten", profile, "The migrated suite only supports the rewritten runtime");

        Path pluginZip = Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(pluginZip), "connector.plugin.zip must identify a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("gcs-sink-e2e-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);
        installEmulatorStorage(pluginRoot);

        network = Network.newNetwork();
        kafka = new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("kafka")
                .withListener("kafka:19092");
        fakeGcs = new GenericContainer<>(DockerImageName.parse(FAKE_GCS_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("fake-gcs")
                .withExposedPorts(4443)
                .withCommand(
                        "-scheme", "http", "-port", "4443", "-external-url", "http://fake-gcs:4443")
                .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));

        kafka.start();
        fakeGcs.start();
        gcsBaseUrl = "http://" + fakeGcs.getHost() + ":" + fakeGcs.getMappedPort(4443);
        ensureBucket();

        connect = createConnectContainer(pluginRoot);
        Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);

        JsonNode discovery = getJson("/connector-plugins");
        writeJson(evidenceRoot.resolve("environment/plugin-discovery.json"), discovery);
        assertTrue(
                containsConnector(discovery, CONNECTOR_CLASS),
                "GCS connector was not discovered under its migrated entrypoint");

        JsonNode connectVersion = getJson("/");
        assertEquals("3.9.1", connectVersion.path("version").asText(), "Unexpected Kafka Connect version");
        writeEnvironmentEvidence(pluginZip, connectVersion);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        cleanup(
                "connect: stopped and removed",
                () -> {
                    if (connect != null) {
                        Path workerLog = evidenceRoot.resolve("environment/connect-worker.log");
                        if (!Files.exists(workerLog)) {
                            writeText(workerLog, redact(connect.getLogs()));
                        }
                        connect.stop();
                    }
                },
                failures);
        cleanup(
                "fake-gcs-server: stopped and removed",
                () -> {
                    if (fakeGcs != null) {
                        writeText(
                                evidenceRoot.resolve("environment/fake-gcs-server.log"),
                                redact(fakeGcs.getLogs()));
                        fakeGcs.stop();
                    }
                },
                failures);
        cleanup(
                "kafka: stopped and removed",
                () -> {
                    if (kafka != null) {
                        writeText(evidenceRoot.resolve("environment/kafka.log"), redact(kafka.getLogs()));
                        kafka.stop();
                    }
                },
                failures);
        cleanup("network: removed", () -> {
            if (network != null) {
                network.close();
            }
        }, failures);
        cleanup("temporary plugin extraction and generated adapter: removed", () -> {
            if (extractionRoot != null) {
                deleteRecursively(extractionRoot);
            }
        }, failures);
        if (evidenceRoot != null) {
            writeJson(
                    evidenceRoot.resolve("environment/cleanup.json"),
                    Map.of(
                            "completed_at", Instant.now().toString(),
                            "events", cleanupEvents,
                            "failure_count", failures.size()));
        }
        if (!failures.isEmpty()) {
            Exception cleanupFailure = new Exception("One or more environment cleanup operations failed");
            failures.forEach(cleanupFailure::addSuppressed);
            throw cleanupFailure;
        }
    }

    @Test
    @Order(1)
    void basicByteArrayWrite() throws Exception {
        runScenario("gcs-basic-write", () -> {
            String topic = "gcs-basic-write";
            createTopic(topic, 1);
            startConnector(topic, connectorConfig(topic, 3), 1);
            produce(topic, List.of("alpha", "beta", "gamma"));

            List<String> keys = awaitValue("one committed GCS object", () -> listKeys(topic), k -> k.size() == 1);
            List<String> records = readRecords(keys);
            assertEquals(List.of(objectKey(topic, 0, 0, ".txt")), keys);
            assertEquals(List.of("alpha", "beta", "gamma"), records);
            writeResult("gcs-basic-write", Map.of("keys", keys, "records", records));
        });
    }

    @Test
    @Order(2)
    void taskAssignmentAcrossPartitions() throws Exception {
        runScenario("gcs-task-assignment", () -> {
            String topic = "gcs-task-assignment";
            createTopic(topic, 2);
            Map<String, String> config = connectorConfig(topic, 1);
            config.put("tasks.max", "2");
            startConnector(topic, config, 2);
            produce(topic, 0, List.of("partition-zero"));
            produce(topic, 1, List.of("partition-one"));

            List<String> keys = awaitValue("two partition objects", () -> listKeys(topic), k -> k.size() == 2);
            JsonNode status = getJson("/connectors/" + topic + "/status");
            assertEquals(2, status.path("tasks").size());
            assertEquals(
                    List.of(objectKey(topic, 0, 0, ".txt"), objectKey(topic, 1, 0, ".txt")),
                    keys);
            writeResult("gcs-task-assignment", Map.of("keys", keys, "status", status));
        });
    }

    @Test
    @Order(3)
    void offsetRecoveryAfterTaskRestart() throws Exception {
        runScenario("gcs-offset-recovery", () -> {
            String topic = "gcs-offset-recovery";
            createTopic(topic, 1);
            startConnector(topic, connectorConfig(topic, 1), 1);
            produce(topic, List.of("before-restart"));
            awaitValue("first object", () -> listKeys(topic), k -> k.size() == 1);
            post("/connectors/" + topic + "/tasks/0/restart", Map.of());
            awaitRunning(topic, 1);
            produce(topic, List.of("after-restart"));

            List<String> keys = awaitValue("second object", () -> listKeys(topic), k -> k.size() == 2);
            List<String> records = readRecords(keys);
            assertEquals(
                    List.of(objectKey(topic, 0, 0, ".txt"), objectKey(topic, 0, 1, ".txt")),
                    keys);
            assertEquals(List.of("before-restart", "after-restart"), records);
            writeResult("gcs-offset-recovery", Map.of("keys", keys, "records", records));
        });
    }

    @Test
    @Order(4)
    void deliveryOrderingWithinPartition() throws Exception {
        runScenario("gcs-delivery-ordering", () -> {
            String topic = "gcs-delivery-ordering";
            List<String> expected = List.of("first", "second", "third");
            createTopic(topic, 1);
            startConnector(topic, connectorConfig(topic, 3), 1);
            produce(topic, expected);

            List<String> keys = awaitValue("ordered object", () -> listKeys(topic), k -> k.size() == 1);
            List<String> records = readRecords(keys);
            assertEquals(List.of(objectKey(topic, 0, 0, ".txt")), keys);
            assertEquals(expected, records);
            writeResult("gcs-delivery-ordering", Map.of("keys", keys, "records", records));
        });
    }

    @Test
    @Order(5)
    void batchingBackpressure() throws Exception {
        runScenario("gcs-batching-backpressure", () -> {
            String topic = "gcs-batching-backpressure";
            createTopic(topic, 1);
            startConnector(topic, connectorConfig(topic, 3), 1);
            produce(topic, List.of("one", "two"));
            Thread.sleep(2500);
            List<String> before = listKeys(topic);
            assertTrue(before.isEmpty(), "A partial batch was committed: " + before);
            produce(topic, List.of("three"));

            List<String> keys = awaitValue("full batch object", () -> listKeys(topic), k -> k.size() == 1);
            List<String> records = readRecords(keys);
            assertEquals(List.of(objectKey(topic, 0, 0, ".txt")), keys);
            assertEquals(List.of("one", "two", "three"), records);
            writeResult(
                    "gcs-batching-backpressure",
                    Map.of("before", before, "keys", keys, "records", records));
        });
    }

    @Test
    @Order(6)
    void schemaEvolution() throws Exception {
        runScenario("gcs-schema-evolution", () -> {
            String topic = "gcs-schema-evolution";
            String v1 = """
                    {
                      "schema": {
                        "type": "struct",
                        "fields": [{"field": "id", "type": "int32"}],
                        "optional": false,
                        "name": "Fixture",
                        "version": 1
                      },
                      "payload": {"id": 1}
                    }
                    """.strip();
            String v2 = """
                    {
                      "schema": {
                        "type": "struct",
                        "fields": [
                          {"field": "id", "type": "int32"},
                          {"field": "label", "type": "string", "optional": true}
                        ],
                        "optional": false,
                        "name": "Fixture",
                        "version": 2
                      },
                      "payload": {"id": 2, "label": "new"}
                    }
                    """.strip();
            createTopic(topic, 1);
            Map<String, String> config = connectorConfig(topic, 1);
            config.put("format.class", "io.automq.connect.gcs.format.json.JsonFormat");
            config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
            config.put("value.converter.schemas.enable", "true");
            startConnector(topic, config, 1);
            produce(topic, List.of(v1, v2));

            List<String> keys = awaitValue("two schema objects", () -> listKeys(topic), k -> k.size() == 2);
            List<String> records = readRecords(keys);
            assertEquals(
                    List.of(objectKey(topic, 0, 0, ".json"), objectKey(topic, 0, 1, ".json")),
                    keys);
            assertEquals(
                    List.of(JSON.readTree("{\"id\":1}"), JSON.readTree("{\"id\":2,\"label\":\"new\"}")),
                    parseJsonRecords(records));
            writeResult("gcs-schema-evolution", Map.of("keys", keys, "records", records));
        });
    }

    @Test
    @Order(7)
    void observabilityAndOperations() throws Exception {
        runScenario("gcs-observability-operations", () -> {
            String topic = "gcs-observability-operations";
            createTopic(topic, 1);
            JsonNode status = startConnector(topic, connectorConfig(topic, 1), 1);
            produce(topic, List.of("observable"));

            List<String> keys = awaitValue("observable object", () -> listKeys(topic), k -> k.size() == 1);
            List<String> records = readRecords(keys);
            assertEquals("RUNNING", status.path("connector").path("state").asText());
            assertEquals("RUNNING", status.path("tasks").get(0).path("state").asText());
            assertTrue(connect.getLogs().contains(topic), "Worker log does not contain the connector name");
            assertEquals(List.of(objectKey(topic, 0, 0, ".txt")), keys);
            assertEquals(List.of("observable"), records);
            writeResult(
                    "gcs-observability-operations",
                    Map.of(
                            "status", status,
                            "keys", keys,
                            "records", records,
                            "log_contains_connector", true));
        });
    }

    @Test
    @Order(8)
    void externalSystemRecovery() throws Exception {
        runScenario("gcs-external-system-recovery", () -> {
            String topic = "gcs-external-system-recovery";
            createTopic(topic, 1);
            Map<String, String> config = connectorConfig(topic, 1);
            config.put("gcs.part.retries", "10");
            config.put("gcs.retry.backoff.ms", "500");
            startConnector(topic, config, 1);
            pauseContainer(fakeGcs);
            try {
                produce(topic, List.of("after-gcs-outage"));
                Thread.sleep(3000);
            } finally {
                unpauseContainer(fakeGcs);
            }

            List<String> keys = awaitValue(
                    "object after GCS emulator recovery", () -> listKeys(topic), k -> k.size() == 1);
            List<String> records = readRecords(keys);
            assertEquals(List.of(objectKey(topic, 0, 0, ".txt")), keys);
            assertEquals(List.of("after-gcs-outage"), records);
            writeResult("gcs-external-system-recovery", Map.of("keys", keys, "records", records));
        });
    }

    @Test
    @Order(9)
    void connectWorkerRecovery() throws Exception {
        runScenario("gcs-connect-worker-recovery", () -> {
            String topic = "gcs-connect-worker-recovery";
            createTopic(topic, 1);
            startConnector(topic, connectorConfig(topic, 1), 1);
            produce(topic, List.of("before-worker-restart"));
            awaitValue("first worker object", () -> listKeys(topic), k -> k.size() == 1);
            DockerClientFactory.instance().client().restartContainerCmd(connect.getContainerId()).exec();
            refreshConnectBaseUrl();
            JsonNode status = awaitRunning(topic, 1);
            produce(topic, List.of("after-worker-restart"));

            List<String> keys = awaitValue("second worker object", () -> listKeys(topic), k -> k.size() == 2);
            List<String> records = readRecords(keys);
            assertEquals("RUNNING", status.path("connector").path("state").asText());
            assertEquals("RUNNING", status.path("tasks").get(0).path("state").asText());
            assertEquals(
                    List.of(objectKey(topic, 0, 0, ".txt"), objectKey(topic, 0, 1, ".txt")),
                    keys);
            assertEquals(List.of("before-worker-restart", "after-worker-restart"), records);
            writeResult("gcs-connect-worker-recovery", Map.of("keys", keys, "records", records));
        });
    }

    @Test
    @Order(10)
    void kafkaRecovery() throws Exception {
        runScenario("gcs-kafka-recovery", () -> {
            String topic = "gcs-kafka-recovery";
            createTopic(topic, 1);
            startConnector(topic, connectorConfig(topic, 1), 1);
            pauseContainer(kafka);
            try {
                Thread.sleep(3000);
            } finally {
                unpauseContainer(kafka);
            }
            produce(topic, List.of("after-kafka-outage"));

            List<String> keys = awaitValue("object after Kafka recovery", () -> listKeys(topic), k -> k.size() == 1);
            List<String> records = readRecords(keys);
            assertEquals(List.of(objectKey(topic, 0, 0, ".txt")), keys);
            assertEquals(List.of("after-kafka-outage"), records);
            writeResult("gcs-kafka-recovery", Map.of("keys", keys, "records", records));
        });
    }

    private void runScenario(String id, CheckedRunnable body) throws Exception {
        Instant started = Instant.now();
        try {
            body.run();
        } catch (Throwable failure) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("scenario_id", id);
            details.put("failed_at", Instant.now().toString());
            details.put("exception", failure.toString());
            details.put("stack_trace", stack(failure));
            details.put("connect_status", getJsonQuietly("/connectors/" + id + "/status"));
            details.put("last_rest_failure", lastRestFailure);
            writeJson(scenarioPath(id, "failure.json"), details);
            if (failure instanceof Exception exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new RuntimeException(failure);
        } finally {
            try {
                deleteConnector(id);
            } catch (Exception cleanupFailure) {
                writeText(scenarioPath(id, "cleanup-failure.txt"), stack(cleanupFailure));
            }
            writeJson(
                    scenarioPath(id, "timeline.json"),
                    Map.of("started_at", started.toString(), "ended_at", Instant.now().toString()));
        }
    }

    private JsonNode startConnector(String name, Map<String, String> config, int tasks) throws Exception {
        String response = post("/connectors", Map.of("name", name, "config", config));
        writeJson(scenarioPath(name, "connector-create.json"), JSON.readTree(redact(response)));
        return awaitRunning(name, tasks);
    }

    private JsonNode awaitRunning(String name, int expectedTasks) throws Exception {
        JsonNode status = awaitValue(
                name + " RUNNING",
                () -> getJsonQuietly("/connectors/" + name + "/status"),
                value -> {
                    if (value == null
                            || !"RUNNING".equals(value.path("connector").path("state").asText())
                            || value.path("tasks").size() != expectedTasks) {
                        return false;
                    }
                    for (JsonNode task : value.path("tasks")) {
                        if (!"RUNNING".equals(task.path("state").asText())) {
                            return false;
                        }
                    }
                    return true;
                });
        writeJson(scenarioPath(name, "connect-status.json"), status);
        return status;
    }

    private Map<String, String> connectorConfig(String topic, int flushSize) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
        config.put("topics", topic);
        config.put("gcs.bucket.name", BUCKET);
        config.put("store.url", "http://fake-gcs:4443");
        config.put("gcs.credentials.provider.class", "com.google.api.gax.core.NoCredentialsProvider");
        config.put("gcs.part.size", "5242880");
        config.put("flush.size", Integer.toString(flushSize));
        config.put("storage.class", STORAGE_CLASS);
        config.put("format.class", "io.automq.connect.gcs.format.bytearray.ByteArrayFormat");
        config.put("partitioner.class", "io.confluent.connect.storage.partitioner.DefaultPartitioner");
        config.put("format.bytearray.extension", ".txt");
        config.put("format.bytearray.separator", "\n");
        config.put("schema.compatibility", "NONE");
        config.put("behavior.on.null.values", "IGNORE");
        config.put("errors.log.enable", "true");
        config.put("errors.log.include.messages", "false");
        return config;
    }

    private void createTopic(String topic, int partitions) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short)1)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
        }
    }

    private void produce(String topic, List<String> values) throws Exception {
        produce(topic, 0, values);
    }

    private void produce(String topic, int partition, List<String> values) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        properties.put("key.serializer", ByteArraySerializer.class.getName());
        properties.put("value.serializer", ByteArraySerializer.class.getName());
        properties.put("acks", "all");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(properties)) {
            for (int index = 0; index < values.size(); index++) {
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(
                        topic,
                        partition,
                        ("key-" + index).getBytes(UTF_8),
                        values.get(index).getBytes(UTF_8));
                producer.send(record).get(30, TimeUnit.SECONDS);
            }
            producer.flush();
        }
    }

    private List<String> listKeys(String topic) {
        try {
            String prefix = encode("topics/" + topic + "/");
            JsonNode payload = JSON.readTree(gcsGet("/storage/v1/b/" + BUCKET + "/o?prefix=" + prefix));
            List<String> keys = new ArrayList<>();
            for (JsonNode item : payload.path("items")) {
                keys.add(item.path("name").asText());
            }
            keys.sort(String::compareTo);
            return keys;
        } catch (Exception failure) {
            throw new RuntimeException(failure);
        }
    }

    private List<String> readRecords(List<String> keys) {
        try {
            List<String> records = new ArrayList<>();
            for (String key : keys) {
                String path = "/download/storage/v1/b/" + BUCKET + "/o/" + encode(key) + "?alt=media";
                new String(gcsGetBytes(path), UTF_8).lines().forEach(records::add);
            }
            return records;
        } catch (Exception failure) {
            throw new RuntimeException(failure);
        }
    }

    private List<JsonNode> parseJsonRecords(List<String> records) throws IOException {
        List<JsonNode> parsed = new ArrayList<>();
        for (String record : records) {
            parsed.add(JSON.readTree(record));
        }
        return parsed;
    }

    private void ensureBucket() throws Exception {
        String body = JSON.writeValueAsString(Map.of("name", BUCKET));
        HttpRequest request = HttpRequest.newBuilder(URI.create(gcsBaseUrl + "/storage/v1/b?project=" + PROJECT))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if ((response.statusCode() < 200 || response.statusCode() >= 300) && response.statusCode() != 409) {
            throw new IOException("create bucket returned " + response.statusCode() + ": " + response.body());
        }
    }

    private GenericContainer<?> createConnectContainer(Path pluginRoot) {
        String properties = String.join(
                "\n",
                "bootstrap.servers=kafka:19092",
                "group.id=gcs-e2e-connect",
                "key.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "value.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "config.storage.topic=gcs-e2e-configs",
                "offset.storage.topic=gcs-e2e-offsets",
                "status.storage.topic=gcs-e2e-status",
                "config.storage.replication.factor=1",
                "offset.storage.replication.factor=1",
                "status.storage.replication.factor=1",
                "listeners=http://0.0.0.0:8083",
                "rest.advertised.host.name=connect",
                "plugin.path=/opt/connectors",
                "offset.flush.interval.ms=1000",
                "");
        return new GenericContainer<>(DockerImageName.parse(KAFKA_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("connect")
                .withExposedPorts(8083)
                .withCopyFileToContainer(MountableFile.forHostPath(pluginRoot), "/opt/connectors/gcs")
                .withCopyToContainer(
                        Transferable.of(properties.getBytes(UTF_8), 0644),
                        "/opt/e2e/connect-distributed.properties")
                .withEnv("GCS_EMULATOR_ENDPOINT", "http://fake-gcs:4443")
                .withCommand(
                        "/bin/bash",
                        "-c",
                        "/opt/kafka/bin/connect-distributed.sh /opt/e2e/connect-distributed.properties")
                .withLogConsumer(this::appendConnectLog)
                .withStartupAttempts(1)
                .waitingFor(Wait.forHttp("/connector-plugins").forStatusCode(200)
                        .withStartupTimeout(Duration.ofMinutes(8)));
    }

    private void installEmulatorStorage(Path pluginRoot) throws Exception {
        Path sourceRoot = extractionRoot.resolve("adapter-source");
        Path classesRoot = extractionRoot.resolve("adapter-classes");
        Path source = sourceRoot.resolve("io/automq/connectorfactory/evaluate/EmulatorGcsStorage.java");
        Files.createDirectories(source.getParent());
        Files.createDirectories(classesRoot);
        Files.writeString(source, ADAPTER_SOURCE, UTF_8);

        Path lib = pluginRoot.resolve("lib");
        String pluginClasspath;
        try (Stream<Path> jars = Files.list(lib)) {
            pluginClasspath = jars.filter(path -> path.getFileName().toString().endsWith(".jar"))
                    .sorted()
                    .map(Path::toString)
                    .reduce((left, right) -> left + java.io.File.pathSeparator + right)
                    .orElseThrow();
        }
        String classpath = pluginClasspath + java.io.File.pathSeparator + System.getProperty("java.class.path");
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            throw new IllegalStateException("A JDK compiler is required to build the runtime-only emulator adapter");
        }
        int exit = compiler.run(
                null,
                null,
                null,
                "-classpath",
                classpath,
                "-d",
                classesRoot.toString(),
                source.toString());
        if (exit != 0) {
            throw new IllegalStateException("Emulator storage adapter compilation failed with exit " + exit);
        }

        Path jar = lib.resolve("e2e-gcs-emulator-storage.jar");
        try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar));
            Stream<Path> classes = Files.walk(classesRoot)) {
            for (Path file : classes.filter(Files::isRegularFile).sorted().toList()) {
                String name = classesRoot.relativize(file).toString().replace(java.io.File.separatorChar, '/');
                output.putNextEntry(new JarEntry(name));
                Files.copy(file, output);
                output.closeEntry();
            }
        }
    }

    private String get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();
        return send(request);
    }

    private JsonNode getJson(String path) throws Exception {
        return JSON.readTree(get(path));
    }

    private JsonNode getJsonQuietly(String path) {
        try {
            JsonNode value = getJson(path);
            lastRestFailure = null;
            return value;
        } catch (Exception failure) {
            lastRestFailure = failure.toString();
            return null;
        }
    }

    private String post(String path, Object body) throws Exception {
        String json = JSON.writeValueAsString(body);
        HttpRequest request = HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
        return send(request);
    }

    private String send(HttpRequest request) throws Exception {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(
                    request.method() + " " + request.uri().getPath() + " returned " + response.statusCode()
                            + ": " + redact(response.body()));
        }
        return response.body();
    }

    private String gcsGet(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(gcsBaseUrl + path))
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("GCS GET " + path + " returned " + response.statusCode() + ": " + response.body());
        }
        return response.body();
    }

    private byte[] gcsGetBytes(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(gcsBaseUrl + path))
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();
        HttpResponse<byte[]> response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("GCS GET " + path + " returned " + response.statusCode());
        }
        return response.body();
    }

    private void deleteConnector(String name) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + name))
                .timeout(Duration.ofSeconds(30))
                .DELETE()
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 404 && (response.statusCode() < 200 || response.statusCode() >= 300)) {
            throw new IOException("DELETE returned " + response.statusCode() + ": " + redact(response.body()));
        }
    }

    private void refreshConnectBaseUrl() {
        var inspected = DockerClientFactory.instance()
                .client()
                .inspectContainerCmd(connect.getContainerId())
                .exec();
        var bindings = inspected.getNetworkSettings().getPorts().getBindings().get(ExposedPort.tcp(8083));
        if (bindings == null || bindings.length == 0) {
            throw new IllegalStateException("Connect REST port is not mapped after restart");
        }
        connectBaseUrl = "http://127.0.0.1:" + bindings[0].getHostPortSpec();
        http = newHttpClient();
    }

    private void pauseContainer(GenericContainer<?> container) {
        DockerClientFactory.instance().client().pauseContainerCmd(container.getContainerId()).exec();
    }

    private void unpauseContainer(GenericContainer<?> container) {
        DockerClientFactory.instance().client().unpauseContainerCmd(container.getContainerId()).exec();
    }

    private void writeEnvironmentEvidence(Path pluginZip, JsonNode connectVersion) throws Exception {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("profile", "rewritten");
        runtime.put("package_origin", "automq");
        runtime.put("kafka_image", KAFKA_IMAGE);
        runtime.put("connect_image", KAFKA_IMAGE);
        runtime.put("fake_gcs_image", FAKE_GCS_IMAGE);
        runtime.put("adapter", "runtime-generated EmulatorGcsStorage using NoCredentials");
        runtime.put("plugin_zip", pluginZip.toString());
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("fake_gcs_container_id", fakeGcs.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);
        writeJson(evidenceRoot.resolve("environment/connect-version.json"), connectVersion);
    }

    private synchronized void appendConnectLog(OutputFrame frame) {
        if (evidenceRoot == null || frame == null) {
            return;
        }
        try {
            Files.writeString(
                    evidenceRoot.resolve("environment/connect-worker.log"),
                    redact(frame.getUtf8String()),
                    UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException failure) {
            failure.printStackTrace(System.err);
        }
    }

    private void writeResult(String id, Map<String, ?> observations) throws IOException {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scenario_id", id);
        result.put("observed_at", Instant.now().toString());
        result.putAll(observations);
        writeJson(scenarioPath(id, "result.json"), result);
    }

    private Path scenarioPath(String id, String file) {
        return evidenceRoot.resolve("scenarios").resolve(id).resolve(file);
    }

    private Path evidenceRoot() throws IOException {
        String configured = System.getProperty("connector.evidence.dir", "").trim();
        Path root = configured.isEmpty()
                ? Path.of("target", "e2e-evidence").toAbsolutePath()
                : Path.of(configured).toAbsolutePath().normalize();
        Files.createDirectories(root.resolve("environment"));
        Files.createDirectories(root.resolve("scenarios"));
        return root;
    }

    private static boolean containsConnector(JsonNode discovery, String className) {
        for (JsonNode plugin : discovery) {
            if (className.equals(plugin.path("class").asText())) {
                return true;
            }
        }
        return false;
    }

    private static String objectKey(String topic, int partition, int offset, String extension) {
        return String.format(
                "topics/%s/partition=%d/%s+%d+%010d%s",
                topic,
                partition,
                topic,
                partition,
                offset,
                extension);
    }

    private static String requiredProperty(String name) {
        String value = System.getProperty(name, "").trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("Missing required system property: " + name);
        }
        return value;
    }

    private static HttpClient newHttpClient() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    private static String redact(String value) {
        return value == null
                ? ""
                : value.replaceAll(
                "(?i)(private_key|token|secret|password)([\"' :=]+)[^,}\"'\\s]+",
                "$1$2[REDACTED]");
    }

    private static String stack(Throwable failure) {
        StringWriter writer = new StringWriter();
        failure.printStackTrace(new PrintWriter(writer));
        return writer.toString();
    }

    private static void writeText(Path path, String value) throws IOException {
        Files.createDirectories(path.getParent());
        Files.writeString(path, value, UTF_8);
    }

    private static void writeJson(Path path, Object value) throws IOException {
        Files.createDirectories(path.getParent());
        JSON.writeValue(path.toFile(), value);
    }

    private static String sha256(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[65536];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                digest.update(buffer, 0, read);
            }
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, UTF_8).replace("+", "%20");
    }

    private static Path extractPlugin(Path zip, Path destination) throws IOException {
        try (ZipInputStream input = new ZipInputStream(Files.newInputStream(zip))) {
            ZipEntry entry;
            while ((entry = input.getNextEntry()) != null) {
                Path output = destination.resolve(entry.getName()).normalize();
                if (!output.startsWith(destination)) {
                    throw new IOException("ZIP entry escapes extraction root: " + entry.getName());
                }
                if (entry.isDirectory()) {
                    Files.createDirectories(output);
                } else {
                    Files.createDirectories(output.getParent());
                    Files.copy(input, output, StandardCopyOption.REPLACE_EXISTING);
                }
                input.closeEntry();
            }
        }
        try (Stream<Path> children = Files.list(destination)) {
            List<Path> entries = children.toList();
            if (entries.size() == 1 && Files.isDirectory(entries.get(0))) {
                return entries.get(0);
            }
        }
        return destination;
    }

    private static <T> T awaitValue(String description, Supplier<T> supplier, Predicate<T> predicate)
            throws Exception {
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        T last = null;
        RuntimeException lastFailure = null;
        while (Instant.now().isBefore(deadline)) {
            try {
                last = supplier.get();
                if (predicate.test(last)) {
                    return last;
                }
                lastFailure = null;
            } catch (RuntimeException failure) {
                lastFailure = failure;
            }
            Thread.sleep(1000);
        }
        AssertionError timeout = new AssertionError(
                "Timed out waiting for " + description + "; last value=" + last);
        if (lastFailure != null) {
            timeout.initCause(lastFailure);
        }
        throw timeout;
    }

    private static void deleteRecursively(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private void cleanup(String successEvent, CheckedRunnable action, List<Throwable> failures) {
        try {
            action.run();
            cleanupEvents.add(successEvent);
        } catch (Throwable failure) {
            failures.add(failure);
            cleanupEvents.add(successEvent + " (failed: " + failure + ")");
        }
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }
}
