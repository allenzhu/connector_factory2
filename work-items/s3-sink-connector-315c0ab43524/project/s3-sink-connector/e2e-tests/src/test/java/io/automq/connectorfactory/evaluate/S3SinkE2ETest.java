package io.automq.connectorfactory.evaluate;

import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;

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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.S3Object;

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
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class S3SinkE2ETest {
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS = "io.automq.connect.s3.S3SinkConnector";
    private static final String ACCESS_KEY = "minioadmin";
    private static final String SECRET_KEY = "minioadmin";
    private static final String BUCKET = "evaluate-bucket";
    private static final String MINIO_IMAGE = "minio/minio:RELEASE.2025-05-24T17-08-30Z";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(55);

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
        if (!profile.equals("original") && !profile.equals("rewritten"))
            throw new IllegalArgumentException("Unsupported profile: " + profile);
        Path pluginZip =
                Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(
                Files.isRegularFile(pluginZip),
                "connector.plugin.zip must identify a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("s3-sink-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);
        network = Network.newNetwork();
        kafka =
                new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
                        .withNetwork(network)
                        .withNetworkAliases("kafka")
                        .withListener("kafka:19092");
        minio =
                new GenericContainer<>(DockerImageName.parse(MINIO_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("minio")
                        .withEnv("MINIO_ROOT_USER", ACCESS_KEY)
                        .withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
                        .withExposedPorts(9000)
                        .withCommand("server", "/data", "--console-address", ":9001")
                        .waitingFor(
                                Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));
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
        connect = createConnectContainer(profile, pluginRoot);
        Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);
        String discovery = get("/connector-plugins");
        writeJson(
                evidenceRoot.resolve("environment/plugin-discovery.json"),
                JSON.readTree(discovery));
        assertTrue(discovery.contains(CONNECTOR_CLASS), "S3 connector was not discovered");
        writeEnvironmentEvidence(profile, pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        cleanup(
                "connect: stopped and removed",
                () -> {
                    if (connect != null) {
                        if (!Files.exists(evidenceRoot.resolve("environment/connect-worker.log")))
                            writeText(
                                    evidenceRoot.resolve("environment/connect-worker.log"),
                                    redact(connect.getLogs()));
                        connect.stop();
                    }
                },
                failures);
        cleanup("s3 client: closed", () -> {
            if (s3 != null) s3.close();
        }, failures);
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
        cleanup("network: removed", () -> {
            if (network != null) network.close();
        }, failures);
        cleanup("temporary plugin extraction: removed", () -> {
            if (extractionRoot != null) deleteRecursively(extractionRoot);
        }, failures);
        if (evidenceRoot != null)
            writeJson(
                    evidenceRoot.resolve("environment/cleanup.json"),
                    Map.of(
                            "completed_at",
                            Instant.now().toString(),
                            "events",
                            cleanupEvents,
                            "failure_count",
                            failures.size()));
        if (!failures.isEmpty()) {
            Exception cleanupFailure =
                    new Exception("One or more environment cleanup operations failed");
            failures.forEach(cleanupFailure::addSuppressed);
            throw cleanupFailure;
        }
    }

    @Test
    @Order(1)
    void basicByteArrayWrite() throws Exception {
        runScenario(
                "s3-basic-write",
                () -> {
                    String topic = "s3-basic-write";
                    createTopic(topic, 1);
                    startConnector(topic, connectorConfig(topic, 3), 1);
                    produce(topic, List.of("alpha", "beta", "gamma"));
                    List<String> keys =
                            awaitValue(
                                    "one committed S3 object",
                                    () -> listKeys(topic),
                                    k -> k.size() == 1);
                    List<String> actual = readRecords(keys);
                    if (!actual.equals(List.of("alpha", "beta", "gamma")))
                        throw new AssertionError("ordered records differ: " + actual);
                    writeResult("s3-basic-write", Map.of("keys", keys, "records", actual));
                });
    }

    @Test
    @Order(2)
    void taskAssignmentAcrossPartitions() throws Exception {
        runScenario(
                "s3-task-assignment",
                () -> {
                    String topic = "s3-task-assignment";
                    createTopic(topic, 2);
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("tasks.max", "2");
                    startConnector(topic, config, 2);
                    produce(topic, 0, List.of("partition-zero"));
                    produce(topic, 1, List.of("partition-one"));
                    List<String> keys =
                            awaitValue(
                                    "two partition objects",
                                    () -> listKeys(topic),
                                    k -> k.size() >= 2);
                    JsonNode status = getJson("/connectors/" + topic + "/status");
                    if (status.path("tasks").size() != 2
                            || keys.stream().noneMatch(k -> k.contains("partition=0"))
                            || keys.stream().noneMatch(k -> k.contains("partition=1")))
                        throw new AssertionError(
                                "task/path assignment mismatch: " + status + " " + keys);
                    writeResult("s3-task-assignment", Map.of("keys", keys, "status", status));
                });
    }

    @Test
    @Order(3)
    void offsetRecoveryAfterTaskRestart() throws Exception {
        runScenario(
                "s3-offset-recovery",
                () -> {
                    String topic = "s3-offset-recovery";
                    createTopic(topic, 1);
                    startConnector(topic, connectorConfig(topic, 1), 1);
                    produce(topic, List.of("before-restart"));
                    awaitValue("first object", () -> listKeys(topic), k -> k.size() >= 1);
                    post("/connectors/" + topic + "/tasks/0/restart", Map.of());
                    awaitRunning(topic, 1);
                    produce(topic, List.of("after-restart"));
                    List<String> keys =
                            awaitValue("second object", () -> listKeys(topic), k -> k.size() >= 2);
                    writeResult(
                            "s3-offset-recovery",
                            Map.of("keys", keys, "records", readRecords(keys)));
                });
    }

    @Test
    @Order(4)
    void deliveryOrderingWithinPartition() throws Exception {
        runScenario(
                "s3-delivery-ordering",
                () -> {
                    String topic = "s3-delivery-ordering";
                    createTopic(topic, 1);
                    startConnector(topic, connectorConfig(topic, 3), 1);
                    List<String> expected = List.of("first", "second", "third");
                    produce(topic, expected);
                    List<String> keys =
                            awaitValue("ordered object", () -> listKeys(topic), k -> k.size() == 1);
                    List<String> actual = readRecords(keys);
                    if (!actual.equals(expected))
                        throw new AssertionError("ordering differs: " + actual);
                    writeResult("s3-delivery-ordering", Map.of("keys", keys, "records", actual));
                });
    }

    @Test
    @Order(5)
    void batchingBackpressure() throws Exception {
        runScenario(
                "s3-batching-backpressure",
                () -> {
                    String topic = "s3-batching-backpressure";
                    createTopic(topic, 1);
                    startConnector(topic, connectorConfig(topic, 3), 1);
                    produce(topic, List.of("one", "two"));
                    Thread.sleep(2500);
                    List<String> before = listKeys(topic);
                    if (!before.isEmpty())
                        throw new AssertionError("partial batch was committed: " + before);
                    produce(topic, List.of("three"));
                    List<String> keys =
                            awaitValue(
                                    "full batch object", () -> listKeys(topic), k -> k.size() == 1);
                    writeResult(
                            "s3-batching-backpressure",
                            Map.of("before", before, "keys", keys, "records", readRecords(keys)));
                });
    }

    @Test
    @Order(6)
    void schemaEvolution() throws Exception {
        runScenario(
                "s3-schema-evolution",
                () -> {
                    String topic = "s3-schema-evolution";
                    createTopic(topic, 1);
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("format.class", "io.automq.connect.s3.format.json.JsonFormat");
                    config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
                    config.put("value.converter.schemas.enable", "true");
                    startConnector(topic, config, 1);
                    String v1 =
                            "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"field\":\"id\",\"type\":\"int32\"}],"
                                    + "\"optional\":false,\"name\":\"Fixture\",\"version\":1},"
                                    + "\"payload\":{\"id\":1}}";
                    String v2 =
                            "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"field\":\"id\",\"type\":\"int32\"},"
                                    + "{\"field\":\"label\",\"type\":\"string\",\"optional\":true}],"
                                    + "\"optional\":false,\"name\":\"Fixture\",\"version\":2},"
                                    + "\"payload\":{\"id\":2,\"label\":\"new\"}}";
                    produce(topic, List.of(v1, v2));
                    List<String> keys =
                            awaitValue(
                                    "two schema objects",
                                    () -> listKeys(topic),
                                    k -> k.size() >= 2);
                    List<String> records = readRecords(keys);
                    if (records.stream().noneMatch(r -> r.contains("label")))
                        throw new AssertionError("evolved field missing: " + records);
                    writeResult("s3-schema-evolution", Map.of("keys", keys, "records", records));
                });
    }

    @Test
    @Order(7)
    void observabilityAndOperations() throws Exception {
        runScenario(
                "s3-observability-operations",
                () -> {
                    String topic = "s3-observability-operations";
                    createTopic(topic, 1);
                    JsonNode status = startConnector(topic, connectorConfig(topic, 1), 1);
                    produce(topic, List.of("observable"));
                    List<String> keys =
                            awaitValue(
                                    "observable object", () -> listKeys(topic), k -> k.size() == 1);
                    if (!connect.getLogs().contains(topic))
                        throw new AssertionError("worker log does not contain connector name");
                    writeResult(
                            "s3-observability-operations",
                            Map.of("status", status, "keys", keys, "log_contains_connector", true));
                });
    }

    @Test
    @Order(8)
    void externalSystemRecovery() throws Exception {
        runScenario(
                "s3-external-system-recovery",
                () -> {
                    String topic = "s3-external-system-recovery";
                    createTopic(topic, 1);
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("s3.part.retries", "10");
                    config.put("s3.retry.backoff.ms", "500");
                    startConnector(topic, config, 1);
                    pauseContainer(minio);
                    try {
                        produce(topic, List.of("after-minio-outage"));
                        Thread.sleep(3000);
                    } finally {
                        unpauseContainer(minio);
                    }
                    List<String> keys =
                            awaitValue(
                                    "object after MinIO recovery",
                                    () -> listKeys(topic),
                                    k -> k.size() == 1);
                    writeResult(
                            "s3-external-system-recovery",
                            Map.of("keys", keys, "records", readRecords(keys)));
                });
    }

    @Test
    @Order(9)
    void connectWorkerRecovery() throws Exception {
        runScenario(
                "s3-connect-worker-recovery",
                () -> {
                    String topic = "s3-connect-worker-recovery";
                    createTopic(topic, 1);
                    startConnector(topic, connectorConfig(topic, 1), 1);
                    produce(topic, List.of("before-worker-restart"));
                    awaitValue("first worker object", () -> listKeys(topic), k -> k.size() == 1);
                    DockerClientFactory.instance()
                            .client()
                            .restartContainerCmd(connect.getContainerId())
                            .exec();
                    refreshConnectBaseUrl();
                    awaitRunning(topic, 1);
                    produce(topic, List.of("after-worker-restart"));
                    List<String> keys =
                            awaitValue(
                                    "second worker object",
                                    () -> listKeys(topic),
                                    k -> k.size() >= 2);
                    writeResult(
                            "s3-connect-worker-recovery",
                            Map.of("keys", keys, "records", readRecords(keys)));
                });
    }

    @Test
    @Order(10)
    void kafkaRecovery() throws Exception {
        runScenario(
                "s3-kafka-recovery",
                () -> {
                    String topic = "s3-kafka-recovery";
                    createTopic(topic, 1);
                    startConnector(topic, connectorConfig(topic, 1), 1);
                    pauseContainer(kafka);
                    try {
                        Thread.sleep(3000);
                    } finally {
                        unpauseContainer(kafka);
                    }
                    produce(topic, List.of("after-kafka-outage"));
                    List<String> keys =
                            awaitValue(
                                    "object after Kafka recovery",
                                    () -> listKeys(topic),
                                    k -> k.size() == 1);
                    writeResult(
                            "s3-kafka-recovery",
                            Map.of("keys", keys, "records", readRecords(keys)));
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
                    Map.of("started_at", started.toString(), "ended_at", Instant.now().toString()));
        }
    }

    private JsonNode startConnector(String name, Map<String, String> config, int tasks)
            throws Exception {
        String response = post("/connectors", Map.of("name", name, "config", config));
        writeJson(scenarioPath(name, "connector-create.json"), JSON.readTree(redact(response)));
        return awaitRunning(name, tasks);
    }

    private JsonNode awaitRunning(String name, int expectedTasks) throws Exception {
        JsonNode status =
                awaitValue(
                        name + " RUNNING",
                        () -> getJsonQuietly("/connectors/" + name + "/status"),
                        value -> {
                            if (value == null
                                    || !"RUNNING"
                                    .equals(value.path("connector").path("state").asText())
                                    || value.path("tasks").size() != expectedTasks) return false;
                            for (JsonNode task : value.path("tasks"))
                                if (!"RUNNING".equals(task.path("state").asText())) return false;
                            return true;
                        });
        writeJson(scenarioPath(name, "connect-status.json"), status);
        return status;
    }

    private Map<String, String> connectorConfig(String topic, int flushSize) {
        Map<String, String> c = new LinkedHashMap<>();
        c.put("connector.class", CONNECTOR_CLASS);
        c.put("tasks.max", "1");
        c.put("topics", topic);
        c.put("s3.region", "us-east-1");
        c.put("s3.bucket.name", BUCKET);
        c.put("s3.path.style.access.enabled", "true");
        c.put("aws.access.key.id", ACCESS_KEY);
        c.put("aws.secret.access.key", SECRET_KEY);
        c.put("store.url", "http://minio:9000");
        c.put("s3.part.size", "5242880");
        c.put("flush.size", Integer.toString(flushSize));
        c.put("storage.class", "io.automq.connect.s3.storage.S3Storage");
        c.put("format.class", "io.automq.connect.s3.format.bytearray.ByteArrayFormat");
        c.put("partitioner.class", "io.automq.connect.storage.partitioner.DefaultPartitioner");
        c.put("format.bytearray.extension", ".txt");
        c.put("format.bytearray.separator", "\n");
        c.put("schema.compatibility", "NONE");
        c.put("behavior.on.null.values", "IGNORE");
        c.put("confluent.topic.bootstrap.servers", "kafka:19092");
        c.put("confluent.topic.replication.factor", "1");
        c.put("errors.log.enable", "true");
        c.put("errors.log.include.messages", "false");
        return c;
    }

    private void createTopic(String topic, int partitions) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(p)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
        }
    }

    private void produce(String topic, List<String> values) throws Exception {
        produce(topic, 0, values);
    }

    private void produce(String topic, int partition, List<String> values) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka.getBootstrapServers());
        p.put("key.serializer", ByteArraySerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        p.put("acks", "all");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < values.size(); i++)
                producer.send(
                        new ProducerRecord<>(
                                topic,
                                partition,
                                ("key-" + i).getBytes(UTF_8),
                                values.get(i).getBytes(UTF_8)))
                        .get(30, TimeUnit.SECONDS);
            producer.flush();
        }
    }

    private List<String> listKeys(String topic) {
        try {
            String prefix = "topics/" + topic + "/";
            List<String> keys = new ArrayList<>();
            s3
                    .listObjectsV2(
                            ListObjectsV2Request.builder().bucket(BUCKET).prefix(prefix).build())
                    .contents()
                    .stream()
                    .map(S3Object::key)
                    .forEach(keys::add);
            keys.sort(String::compareTo);
            return keys;
        } catch (NoSuchBucketException missing) {
            return List.of();
        }
    }

    private List<String> readRecords(List<String> keys) {
        List<String> records = new ArrayList<>();
        for (String key : keys)
            s3.getObjectAsBytes(GetObjectRequest.builder().bucket(BUCKET).key(key).build())
                    .asUtf8String()
                    .lines()
                    .forEach(records::add);
        return records;
    }

    private void ensureBucket() {
        try {
            s3.headBucket(b -> b.bucket(BUCKET));
        } catch (Exception missing) {
            s3.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
        }
    }

    private GenericContainer<?> createConnectContainer(String profile, Path pluginRoot)
            throws IOException {
        String properties =
                String.join(
                        "\n",
                        "bootstrap.servers=kafka:19092",
                        "group.id=s3-evaluate-connect",
                        "key.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                        "value.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                        "config.storage.topic=s3-evaluate-configs",
                        "offset.storage.topic=s3-evaluate-offsets",
                        "status.storage.topic=s3-evaluate-status",
                        "config.storage.replication.factor=1",
                        "offset.storage.replication.factor=1",
                        "status.storage.replication.factor=1",
                        "listeners=http://0.0.0.0:8083",
                        "rest.advertised.host.name=connect",
                        "plugin.path=/opt/connectors",
                        "offset.flush.interval.ms=1000",
                        "");
        return new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.1"))
                .withNetwork(network)
                .withNetworkAliases("connect")
                .withExposedPorts(8083)
                .withCopyFileToContainer(
                        MountableFile.forHostPath(pluginRoot), "/opt/connectors/s3")
                .withCopyToContainer(
                        Transferable.of(properties.getBytes(UTF_8), 0644),
                        "/opt/evaluate/connect-distributed.properties")
                .withCommand(
                        "/bin/bash",
                        "-c",
                        "/opt/kafka/bin/connect-distributed.sh"
                                + " /opt/evaluate/connect-distributed.properties")
                .withLogConsumer(this::appendConnectLog)
                .withStartupAttempts(1)
                .waitingFor(
                        Wait.forHttp("/connector-plugins")
                                .forStatusCode(200)
                                .withStartupTimeout(Duration.ofMinutes(8)));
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
        if (response.statusCode() < 200 || response.statusCode() >= 300)
            throw new IOException(
                    request.method()
                            + " "
                            + request.uri().getPath()
                            + " returned "
                            + response.statusCode()
                            + ": "
                            + redact(response.body()));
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
                && (response.statusCode() < 200 || response.statusCode() >= 300))
            throw new IOException(
                    "DELETE returned " + response.statusCode() + ": " + redact(response.body()));
    }

    private void refreshConnectBaseUrl() {
        var inspected =
                DockerClientFactory.instance()
                        .client()
                        .inspectContainerCmd(connect.getContainerId())
                        .exec();
        var bindings =
                inspected.getNetworkSettings().getPorts().getBindings().get(ExposedPort.tcp(8083));
        if (bindings == null || bindings.length == 0)
            throw new IllegalStateException("Connect REST port is not mapped after restart");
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

    private void writeEnvironmentEvidence(String profile, Path pluginZip) throws Exception {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("profile", profile);
        r.put("package_origin", "automq-rewritten");
        r.put("kafka_image", "apache/kafka:3.9.1");
        r.put("connect_image", "apache/kafka:3.9.1");
        r.put("minio_image", MINIO_IMAGE);
        r.put("plugin_zip", pluginZip.toString());
        r.put("plugin_zip_sha256", sha256(pluginZip));
        r.put("started_at", Instant.now().toString());
        r.put("kafka_container_id", kafka.getContainerId());
        r.put("connect_container_id", connect.getContainerId());
        r.put("minio_container_id", minio.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.json"), r);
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
                if (entry.isDirectory()) Files.createDirectories(output);
                else {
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
