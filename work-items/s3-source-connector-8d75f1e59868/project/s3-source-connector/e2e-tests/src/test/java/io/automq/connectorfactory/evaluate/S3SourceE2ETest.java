package io.automq.connectorfactory.evaluate;

import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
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
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class S3SourceE2ETest {
    private static final ObjectMapper JSON =
        new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS = "io.automq.connect.s3.source.S3SourceConnector";
    private static final String ACCESS_KEY = "minioadmin";
    private static final String SECRET_KEY = "minioadmin";
    private static final String BUCKET = "evaluate-source-bucket";
    private static final String MINIO_IMAGE = "minio/minio:RELEASE.2025-05-24T17-08-30Z";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(75);

    private HttpClient http = newHttpClient();
    private final List<String> cleanupEvents = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> minio;
    private GenericContainer<?> connect;
    private S3Client s3;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String lastRestFailure;

    @BeforeAll
    void startEnvironment() throws Exception {
        String profile = requiredProperty("connector.runtime.profile");
        if (!profile.equals("rewritten")) {
            throw new IllegalArgumentException("Unsupported profile: " + profile);
        }
        Path pluginZip =
            Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(
            Files.isRegularFile(pluginZip),
            "connector.plugin.zip must identify a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("s3-source-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);
        network = Network.newNetwork();
        kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"));
        kafka.withNetwork(network);
        kafka.withNetworkAliases("kafka");
        kafka.withListener("kafka:19092");
        minio = new GenericContainer<>(DockerImageName.parse(MINIO_IMAGE));
        minio.withNetwork(network);
        minio.withNetworkAliases("minio");
        minio.withEnv("MINIO_ROOT_USER", ACCESS_KEY);
        minio.withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY);
        minio.withExposedPorts(9000);
        minio.withCommand("server", "/data", "--console-address", ":9001");
        minio.waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));
        kafka.start();
        minio.start();
        s3 =
            S3Client.builder()
                    .endpointOverride(
                        URI.create(
                            "http://"
                                + minio.getHost()
                                + ":"
                                + minio.getMappedPort(9000)))
                    .region(Region.US_EAST_1)
                    .credentialsProvider(
                        StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                    .forcePathStyle(true)
                    .build();
        ensureBucket();
        connect = createConnectContainer(pluginRoot);
        Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);
        String discovery = get("/connector-plugins");
        writeJson(
            evidenceRoot.resolve("environment/plugin-discovery.json"),
            JSON.readTree(discovery));
        assertTrue(discovery.contains(CONNECTOR_CLASS), "S3 source connector was not discovered");
        writeEnvironmentEvidence(pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        cleanup(
            "connect: stopped and removed",
            () -> {
                if (connect != null) {
                    if (!Files.exists(evidenceRoot.resolve("environment/connect-worker.log"))) {
                        writeText(
                            evidenceRoot.resolve("environment/connect-worker.log"),
                            redact(connect.getLogs()));
                    }
                    connect.stop();
                }
            },
            failures);
        cleanup(
            "s3 client: closed",
            () -> {
                if (s3 != null) s3.close();
            },
            failures);
        cleanup(
            "minio: stopped and removed",
            () -> {
                if (minio != null) {
                    writeText(
                        evidenceRoot.resolve("environment/minio.log"),
                        redact(minio.getLogs()));
                    minio.stop();
                }
            },
            failures);
        cleanup(
            "kafka: stopped and removed",
            () -> {
                if (kafka != null) {
                    writeText(
                        evidenceRoot.resolve("environment/kafka.log"),
                        redact(kafka.getLogs()));
                    kafka.stop();
                }
            },
            failures);
        cleanup(
            "network: removed",
            () -> {
                if (network != null) network.close();
            },
            failures);
        cleanup(
            "temporary plugin extraction: removed",
            () -> {
                if (extractionRoot != null) deleteRecursively(extractionRoot);
            },
            failures);
        if (evidenceRoot != null) {
            writeJson(
                evidenceRoot.resolve("environment/cleanup.json"),
                Map.of(
                    "completed_at", Instant.now().toString(),
                    "events", cleanupEvents,
                    "failure_count", failures.size()));
        }
        if (!failures.isEmpty()) {
            Exception cleanupFailure =
                new Exception("One or more environment cleanup operations failed");
            failures.forEach(cleanupFailure::addSuppressed);
            throw cleanupFailure;
        }
    }

    @Test
    @Order(1)
    void mapsByteArrayRecordsAndMetadata() throws Exception {
        String id = "s3-source-data-mapping";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/input.txt", List.of("alpha"));
                Map<String, String> config = connectorConfig(id, id + "/.*\\.txt");
                config.put("file.metadata.headers.enable", "true");
                JsonNode status = startConnector(id, config, 1);
                List<Map<String, Object>> records = consumeRecords(id, 1);
                assertValues(records, List.of("alpha"));
                boolean hasMetadata =
                    records.stream()
                           .allMatch(
                               record ->
                                   !((Map<?, ?>) record.get("headers")).isEmpty());
                if (!hasMetadata)
                    throw new AssertionError(
                        "expected source file metadata headers: " + records);
                writeResult(id, Map.of("status", status, "records", records));
            });
    }

    @Test
    @Order(2)
    void assignsFilesAcrossTasks() throws Exception {
        String id = "s3-source-task-assignment";
        runScenario(
            id,
            () -> {
                String topicA = id + "-a";
                String topicB = id + "-b";
                createTopic(topicA, 1);
                createTopic(topicB, 1);
                putText(id + "/a/input.txt", List.of("from-a"));
                putText(id + "/b/input.txt", List.of("from-b"));
                Map<String, String> config = connectorConfig(topicA, id + "/a/.*\\.txt");
                config.put("tasks.max", "2");
                config.put("task.batch.size", "1");
                config.put(
                    "topic.regex.list",
                    topicA
                        + ":topics/"
                        + id
                        + "/a/.*\\.txt,"
                        + topicB
                        + ":topics/"
                        + id
                        + "/b/.*\\.txt");
                JsonNode status = startConnector(id, config, 2);
                List<Map<String, Object>> recordsA = consumeRecords(topicA, 1);
                List<Map<String, Object>> recordsB = consumeRecords(topicB, 1);
                assertValues(recordsA, List.of("from-a"));
                assertValues(recordsB, List.of("from-b"));
                writeResult(
                    id,
                    Map.of(
                        "status",
                        status,
                        "topic_a_records",
                        recordsA,
                        "topic_b_records",
                        recordsB));
            });
    }

    @Test
    @Order(3)
    void resumesFromOffsetsAfterTaskRestart() throws Exception {
        String id = "s3-source-offset-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/0001.txt", List.of("before-restart"));
                startConnector(id, connectorConfig(id, id + "/.*\\.txt"), 1);
                assertValues(consumeRecords(id, 1), List.of("before-restart"));
                post("/connectors/" + id + "/tasks/0/restart", Map.of());
                awaitRunning(id, 1);
                putText(id + "/0002.txt", List.of("after-restart"));
                List<Map<String, Object>> records = consumeRecords(id, 2);
                assertValues(records, List.of("before-restart", "after-restart"));
                writeResult(id, Map.of("records", records, "duplicates", 0));
            });
    }

    @Test
    @Order(4)
    void preservesOrderingWithinObject() throws Exception {
        String id = "s3-source-delivery-ordering";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/ordered.txt", List.of("first", "second", "third"));
                startConnector(id, connectorConfig(id, id + "/.*\\.txt"), 1);
                List<Map<String, Object>> records = consumeRecords(id, 1);
                assertValues(records, List.of("first\nsecond\nthird"));
                writeResult(id, Map.of("records", records));
            });
    }

    @Test
    @Order(5)
    void honorsRecordBatchMaximum() throws Exception {
        String id = "s3-source-batching-backpressure";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/0001.txt", List.of("one"));
                putText(id + "/0002.txt", List.of("two"));
                putText(id + "/0003.txt", List.of("three"));
                putText(id + "/0004.txt", List.of("four"));
                putText(id + "/0005.txt", List.of("five"));
                Map<String, String> config = connectorConfig(id, id + "/.*\\.txt");
                config.put("record.batch.max.size", "2");
                startConnector(id, config, 1);
                List<Map<String, Object>> records = consumeRecords(id, 5);
                assertValues(records, List.of("one", "two", "three", "four", "five"));
                writeResult(
                    id,
                    Map.of(
                        "configured_batch_max",
                        2,
                        "record_count",
                        records.size(),
                        "records",
                        records));
            });
    }

    @Test
    @Order(6)
    void exposesOperationalStateAndLogs() throws Exception {
        String id = "s3-source-observability-operations";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/observable.txt", List.of("observable"));
                JsonNode status = startConnector(id, connectorConfig(id, id + "/.*\\.txt"), 1);
                List<Map<String, Object>> records = consumeRecords(id, 1);
                assertValues(records, List.of("observable"));
                boolean logContainsConnector = connect.getLogs().contains(id);
                if (!logContainsConnector)
                    throw new AssertionError("worker log does not contain connector name");
                writeResult(
                    id,
                    Map.of(
                        "status",
                        status,
                        "records",
                        records,
                        "log_contains_connector",
                        true));
            });
    }

    @Test
    @Order(7)
    void recoversAfterObjectStoreOutage() throws Exception {
        String id = "s3-source-external-system-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/seed.txt", List.of("before-minio-outage"));
                Map<String, String> config = connectorConfig(id, id + "/.*\\.txt");
                config.put("s3.part.retries", "10");
                config.put("s3.retry.backoff.ms", "500");
                startConnector(id, config, 1);
                assertValues(consumeRecords(id, 1), List.of("before-minio-outage"));
                pauseContainer(minio);
                try {
                    Thread.sleep(3500);
                } finally {
                    unpauseContainer(minio);
                }
                putText(id + "/recovered.txt", List.of("after-minio-outage"));
                List<Map<String, Object>> records = consumeRecords(id, 2);
                assertValues(records, List.of("before-minio-outage", "after-minio-outage"));
                writeResult(id, Map.of("outage_ms", 3500, "records", records));
            });
    }

    @Test
    @Order(8)
    void recoversAfterConnectWorkerRestart() throws Exception {
        String id = "s3-source-connect-worker-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/0001.txt", List.of("before-worker-restart"));
                startConnector(id, connectorConfig(id, id + "/.*\\.txt"), 1);
                assertValues(consumeRecords(id, 1), List.of("before-worker-restart"));
                DockerClientFactory.instance()
                                   .client()
                                   .restartContainerCmd(connect.getContainerId())
                                   .exec();
                refreshConnectBaseUrl();
                awaitValue(
                    "Connect REST after worker restart",
                    () -> getJsonQuietly("/"),
                    value -> value != null);
                awaitRunning(id, 1);
                putText(id + "/0002.txt", List.of("after-worker-restart"));
                List<Map<String, Object>> records = consumeRecords(id, 2);
                assertValues(records, List.of("before-worker-restart", "after-worker-restart"));
                writeResult(id, Map.of("records", records, "duplicates", 0));
            });
    }

    @Test
    @Order(9)
    void recoversAfterKafkaOutage() throws Exception {
        String id = "s3-source-kafka-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                putText(id + "/seed.txt", List.of("before-kafka-outage"));
                startConnector(id, connectorConfig(id, id + "/.*\\.txt"), 1);
                assertValues(consumeRecords(id, 1), List.of("before-kafka-outage"));
                pauseContainer(kafka);
                try {
                    putText(id + "/recovered.txt", List.of("after-kafka-outage"));
                    Thread.sleep(3500);
                } finally {
                    unpauseContainer(kafka);
                }
                List<Map<String, Object>> records = consumeRecords(id, 2);
                assertValues(records, List.of("before-kafka-outage", "after-kafka-outage"));
                writeResult(id, Map.of("outage_ms", 3500, "records", records));
            });
    }

    @Test
    @Order(10)
    void routesMalformedJsonToConnectorErrorTopic() throws Exception {
        String id = "s3-source-error-retry-dlq";
        String errorTopic = "error-" + id;
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                createTopic(errorTopic, 1);
                putText(id + "/0001-bad.json", List.of("not-json"));
                putText(id + "/0002-good.json", List.of("{\"ok\":true}"));
                Map<String, String> config = connectorConfig(id, id + "/.*\\.json");
                config.put("format.class", "io.automq.connect.s3.format.json.JsonFormat");
                config.put("format.json.schema.enable", "false");
                config.put("behavior.on.error", "ignore");
                config.put("parse.error.topic.prefix", "error");
                config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
                config.put("value.converter.schemas.enable", "false");
                JsonNode status = startConnector(id, config, 1);
                List<Map<String, Object>> validRecords = consumeRecords(id, 1);
                JsonNode validValue = JSON.readTree((String) validRecords.get(0).get("value"));
                if (!validValue.path("ok").asBoolean())
                    throw new AssertionError(
                        "valid JSON record was not preserved: " + validValue);
                List<Map<String, Object>> errorRecords = consumeRecords(errorTopic, 1);
                boolean hasErrorContext =
                    errorRecords.stream()
                                .anyMatch(
                                    record ->
                                        !((Map<?, ?>) record.get("headers")).isEmpty());
                if (!hasErrorContext)
                    throw new AssertionError(
                        "error topic record lacks file/exception context: " + errorRecords);
                writeResult(
                    id,
                    Map.of(
                        "status",
                        status,
                        "valid_records",
                        validRecords,
                        "error_topic",
                        errorTopic,
                        "error_records",
                        errorRecords));
            });
    }

    @Test
    @Order(11)
    void readsEmbeddedJsonSchemaEvolution() throws Exception {
        String id = "s3-source-schema-evolution";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                String v1 =
                    "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"field\":\"id\","
                        + "\"type\":\"int32\"}],\"optional\":false,\"name\":\"Fixture\","
                        + "\"version\":1},\"payload\":{\"id\":1}}";
                String v2 =
                    "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"field\":\"id\","
                        + "\"type\":\"int32\"},{\"field\":\"label\",\"type\":\"string\","
                        + "\"optional\":true}],\"optional\":false,\"name\":\"Fixture\","
                        + "\"version\":2},\"payload\":{\"id\":2,\"label\":\"new\"}}";
                putText(id + "/schemas.json", List.of(v1, v2));
                Map<String, String> config = connectorConfig(id, id + "/.*\\.json");
                config.put("format.class", "io.automq.connect.s3.format.json.JsonFormat");
                config.put("format.json.schema.enable", "true");
                config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
                config.put("value.converter.schemas.enable", "true");
                startConnector(id, config, 1);
                List<Map<String, Object>> records = consumeRecords(id, 2);
                JsonNode actualV1 = JSON.readTree((String) records.get(0).get("value"));
                JsonNode actualV2 = JSON.readTree((String) records.get(1).get("value"));
                if (actualV1.path("schema").path("version").asInt() != 1
                    || actualV1.path("payload").path("id").asInt() != 1) {
                    throw new AssertionError("schema v1 differs: " + actualV1);
                }
                if (actualV2.path("schema").path("version").asInt() != 2
                    || !"new".equals(actualV2.path("payload").path("label").asText())) {
                    throw new AssertionError("schema v2 differs: " + actualV2);
                }
                writeResult(
                    id,
                    Map.of(
                        "records",
                        records,
                        "schema_versions",
                        List.of(1, 2),
                        "evolved_field",
                        "label"));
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
            if (failure instanceof Exception exception) throw exception;
            if (failure instanceof Error error) throw error;
            throw new RuntimeException(failure);
        } finally {
            try {
                deleteConnector(id);
            } catch (Exception cleanupFailure) {
                writeText(scenarioPath(id, "cleanup-failure.txt"), stack(cleanupFailure));
            }
            writeJson(
                scenarioPath(id, "timeline.json"),
                Map.of(
                    "started_at", started.toString(),
                    "ended_at", Instant.now().toString()));
        }
    }

    private JsonNode startConnector(String name, Map<String, String> config, int expectedTasks)
        throws Exception {
        String response = post("/connectors", Map.of("name", name, "config", config));
        writeJson(scenarioPath(name, "connector-create.json"), JSON.readTree(redact(response)));
        return awaitRunning(name, expectedTasks);
    }

    private JsonNode awaitRunning(String name, int expectedTasks) throws Exception {
        JsonNode status =
            awaitValue(
                name + " RUNNING",
                () -> getJsonQuietly("/connectors/" + name + "/status"),
                value -> {
                    if (value == null
                        || !"RUNNING"
                                 .equals(value.path("connector").path("state").asText()))
                        return false;
                    if (value.path("tasks").size() != expectedTasks) return false;
                    for (JsonNode task : value.path("tasks")) {
                        if (!"RUNNING".equals(task.path("state").asText())) return false;
                    }
                    return true;
                });
        writeJson(scenarioPath(name, "connect-status.json"), status);
        return status;
    }

    private Map<String, String> connectorConfig(String topic, String objectRegex) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
        config.put("mode", "GENERIC");
        config.put("topic.regex.list", topic + ":topics/" + objectRegex);
        config.put("s3.bucket.name", BUCKET);
        config.put("s3.region", "us-east-1");
        config.put("s3.path.style.access", "true");
        config.put("aws.access.key.id", ACCESS_KEY);
        config.put("aws.secret.access.key", SECRET_KEY);
        config.put("store.url", "http://minio:9000");
        config.put("format.class", "io.automq.connect.s3.format.bytearray.ByteArrayFormat");
        config.put("format.bytearray.extension", ".txt");
        config.put("format.bytearray.separator", "\\n");
        config.put("file.discovery.starting.timestamp", "0");
        config.put("s3.poll.interval.ms", "1000");
        config.put("poll.interval.ms", "1000");
        config.put("record.batch.max.size", "200");
        config.put("confluent.license", "");
        config.put("confluent.topic.bootstrap.servers", "kafka:19092");
        config.put("confluent.topic.replication.factor", "1");
        config.put("errors.log.enable", "true");
        config.put("errors.log.include.messages", "false");
        return config;
    }

    private void createTopic(String topic, int partitions) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                 .all()
                 .get(30, TimeUnit.SECONDS);
        }
    }

    private void putText(String key, List<String> values) {
        String content = String.join("\n", values);
        s3.putObject(
            PutObjectRequest.builder()
                            .bucket(BUCKET)
                            .key("topics/" + key)
                            .contentType("text/plain")
                            .build(),
            RequestBody.fromString(content, UTF_8));
    }

    private List<Map<String, Object>> consumeRecords(String topic, int expected) throws Exception {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "evaluate-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            ByteArrayDeserializer.class.getName());
        properties.put(
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            ByteArrayDeserializer.class.getName());
        List<Map<String, Object>> records = new ArrayList<>();
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        Instant settleDeadline = null;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of(topic));
            while (Instant.now().isBefore(deadline)) {
                consumer.poll(Duration.ofSeconds(1))
                        .forEach(
                            record -> {
                                Map<String, Object> observed = new LinkedHashMap<>();
                                observed.put("topic", record.topic());
                                observed.put("partition", record.partition());
                                observed.put("offset", record.offset());
                                observed.put(
                                    "key",
                                    record.key() == null
                                        ? null
                                        : new String(record.key(), UTF_8));
                                observed.put(
                                    "value",
                                    record.value() == null
                                        ? null
                                        : new String(record.value(), UTF_8));
                                Map<String, String> headers = new LinkedHashMap<>();
                                for (Header header : record.headers()) {
                                    headers.put(
                                        header.key(),
                                        header.value() == null
                                            ? null
                                            : new String(header.value(), UTF_8));
                                }
                                observed.put("headers", headers);
                                records.add(observed);
                            });
                if (records.size() >= expected && settleDeadline == null) {
                    settleDeadline = Instant.now().plusSeconds(3);
                }
                if (settleDeadline != null && Instant.now().isAfter(settleDeadline)) break;
            }
        }
        if (records.size() != expected) {
            throw new AssertionError(
                "expected exactly "
                    + expected
                    + " records from "
                    + topic
                    + " but observed "
                    + records.size()
                    + ": "
                    + records);
        }
        return records;
    }

    private static void assertValues(List<Map<String, Object>> records, List<String> expected) {
        List<String> actual = records.stream().map(record -> (String) record.get("value")).toList();
        if (!actual.equals(expected))
            throw new AssertionError(
                "record values differ; expected=" + expected + ", actual=" + actual);
    }

    private void ensureBucket() {
        try {
            s3.headBucket(builder -> builder.bucket(BUCKET));
        } catch (Exception missing) {
            s3.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
        }
    }

    private GenericContainer<?> createConnectContainer(Path pluginRoot) throws IOException {
        String properties =
            String.join(
                "\n",
                "bootstrap.servers=kafka:19092",
                "group.id=s3-source-evaluate-connect",
                "key.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "value.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "config.storage.topic=s3-source-evaluate-configs",
                "offset.storage.topic=s3-source-evaluate-offsets",
                "status.storage.topic=s3-source-evaluate-status",
                "config.storage.replication.factor=1",
                "offset.storage.replication.factor=1",
                "status.storage.replication.factor=1",
                "listeners=http://0.0.0.0:8083",
                "rest.advertised.host.name=connect",
                "plugin.path=/opt/connectors",
                "offset.flush.interval.ms=1000",
                "");
        GenericContainer<?> connect =
            new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.1"));
        connect.withNetwork(network);
        connect.withNetworkAliases("connect");
        connect.withExposedPorts(8083);
        connect.withCopyFileToContainer(
            MountableFile.forHostPath(pluginRoot), "/opt/connectors/s3-source");
        connect.withCopyToContainer(
            Transferable.of(properties.getBytes(UTF_8), 0644),
            "/opt/evaluate/connect-distributed.properties");
        connect.withCommand(
            "/bin/bash",
            "-c",
            "/opt/kafka/bin/connect-distributed.sh"
                + " /opt/evaluate/connect-distributed.properties");
        connect.withLogConsumer(this::appendConnectLog);
        connect.withStartupAttempts(1);
        connect.waitingFor(
            Wait.forHttp("/connector-plugins")
                .forStatusCode(200)
                .withStartupTimeout(Duration.ofMinutes(8)));
        return connect;
    }

    private String get(String path) throws Exception {
        return send(
            HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                       .timeout(Duration.ofSeconds(30))
                       .GET()
                       .build());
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
        return send(
            HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                       .timeout(Duration.ofSeconds(30))
                       .header("Content-Type", "application/json")
                       .POST(HttpRequest.BodyPublishers.ofString(json))
                       .build());
    }

    private String send(HttpRequest request) throws Exception {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(
                request.method()
                    + " "
                    + request.uri().getPath()
                    + " returned "
                    + response.statusCode()
                    + ": "
                    + redact(response.body()));
        }
        return response.body();
    }

    private void deleteConnector(String name) throws Exception {
        HttpRequest request =
            HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + name))
                       .timeout(Duration.ofSeconds(30))
                       .DELETE()
                       .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 404
            && (response.statusCode() < 200 || response.statusCode() >= 300)) {
            throw new IOException(
                "DELETE returned " + response.statusCode() + ": " + redact(response.body()));
        }
    }

    private void refreshConnectBaseUrl() {
        var inspected =
            DockerClientFactory.instance()
                               .client()
                               .inspectContainerCmd(connect.getContainerId())
                               .exec();
        var bindings =
            inspected.getNetworkSettings().getPorts().getBindings().get(ExposedPort.tcp(8083));
        if (bindings == null || bindings.length == 0) {
            throw new IllegalStateException("Connect REST port is not mapped after restart");
        }
        connectBaseUrl = "http://127.0.0.1:" + bindings[0].getHostPortSpec();
        http = newHttpClient();
    }

    private void pauseContainer(GenericContainer<?> container) {
        DockerClientFactory.instance()
                           .client()
                           .pauseContainerCmd(container.getContainerId())
                           .exec();
    }

    private void unpauseContainer(GenericContainer<?> container) {
        DockerClientFactory.instance()
                           .client()
                           .unpauseContainerCmd(container.getContainerId())
                           .exec();
    }

    private void writeEnvironmentEvidence(Path pluginZip) throws Exception {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("profile", "rewritten");
        runtime.put("package_origin", "confluent");
        runtime.put("kafka_image", "apache/kafka:3.9.1");
        runtime.put("connect_image", "apache/kafka:3.9.1");
        runtime.put("minio_image", MINIO_IMAGE);
        runtime.put("plugin_zip", pluginZip.toString());
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("minio_container_id", minio.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);
        writeJson(evidenceRoot.resolve("environment/connect-version.json"), getJson("/"));
    }

    private synchronized void appendConnectLog(OutputFrame frame) {
        if (evidenceRoot == null || frame == null) return;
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
        Path root =
            configured.isEmpty()
                ? Path.of("target", "evaluate-evidence").toAbsolutePath()
                : Path.of(configured).toAbsolutePath().normalize();
        Files.createDirectories(root.resolve("environment"));
        Files.createDirectories(root.resolve("scenarios"));
        return root;
    }

    private static String requiredProperty(String name) {
        String value = System.getProperty(name, "").trim();
        if (value.isEmpty())
            throw new IllegalArgumentException("Missing required system property: " + name);
        return value;
    }

    private static HttpClient newHttpClient() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    private static String redact(String value) {
        return value == null
            ? ""
            : value.replace(SECRET_KEY, "[REDACTED_SECRET]")
               .replace(ACCESS_KEY, "[REDACTED_ACCESS]");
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
            while ((read = input.read(buffer)) >= 0) digest.update(buffer, 0, read);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static Path extractPlugin(Path zip, Path destination) throws IOException {
        try (ZipInputStream input = new ZipInputStream(Files.newInputStream(zip))) {
            ZipEntry entry;
            while ((entry = input.getNextEntry()) != null) {
                Path output = destination.resolve(entry.getName()).normalize();
                if (!output.startsWith(destination))
                    throw new IOException("ZIP entry escapes extraction root: " + entry.getName());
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
            if (entries.size() == 1 && Files.isDirectory(entries.get(0))) return entries.get(0);
        }
        return destination;
    }

    private static <T> T awaitValue(
        String description, Supplier<T> supplier, Predicate<T> predicate) throws Exception {
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        T last = null;
        RuntimeException lastFailure = null;
        while (Instant.now().isBefore(deadline)) {
            try {
                last = supplier.get();
                if (predicate.test(last)) return last;
                lastFailure = null;
            } catch (RuntimeException failure) {
                lastFailure = failure;
            }
            Thread.sleep(1000);
        }
        AssertionError timeout =
            new AssertionError("Timed out waiting for " + description + "; last value=" + last);
        if (lastFailure != null) timeout.initCause(lastFailure);
        throw timeout;
    }

    private static void deleteRecursively(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList())
                Files.deleteIfExists(path);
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
