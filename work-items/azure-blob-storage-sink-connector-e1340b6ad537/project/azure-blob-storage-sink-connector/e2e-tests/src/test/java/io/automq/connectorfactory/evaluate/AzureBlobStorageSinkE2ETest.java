package io.automq.connectorfactory.evaluate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AzureBlobStorageSinkE2ETest {
    private static final ObjectMapper JSON =
        new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String REWRITTEN_CONNECTOR_CLASS =
        "io.automq.connect.azure.blob.AzureBlobStorageSinkConnector";
    private static final String ACCOUNT_NAME = "devstoreaccount1";
    private static final String ACCOUNT_KEY =
        Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes(UTF_8));
    private static final String CONTAINER_NAME = "evaluate-container";
    private static final String TOPIC = "azure-evaluate-topic";
    private static final String CONNECTOR_NAME = "azure-evaluate-sink";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofMinutes(3);

    private HttpClient http = newHttpClient();
    private final List<String> cleanupEvents = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> azurite;
    private GenericContainer<?> connect;
    private BlobContainerClient blobContainer;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String lastRestFailure;
    private String runtimeProfile;

    @BeforeAll
    void startEnvironment() throws Exception {
        runtimeProfile = requiredProperty("connector.runtime.profile");
        if (!runtimeProfile.equals("rewritten")) {
            throw new IllegalArgumentException(
                "Unsupported connector.runtime.profile: " + runtimeProfile);
        }

        Path pluginZip =
            Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(
            Files.isRegularFile(pluginZip),
            "connector.plugin.zip must identify a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("azure-blob-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);

        network = Network.newNetwork();
        kafka =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
                                                                           .withNetwork(network)
                                                                           .withNetworkAliases("kafka")
                                                                           .withListener("kafka:19092");
        azurite =
            new GenericContainer<>(
                DockerImageName.parse(
                    "mcr.microsoft.com/azure-storage/azurite:3.35.0"))
                                                                      .withNetwork(network)
                                                                      .withNetworkAliases("azurite")
                                                                      .withEnv("AZURITE_ACCOUNTS",
                                                                          ACCOUNT_NAME + ":" + ACCOUNT_KEY)
                                                                      .withExposedPorts(10000)
                                                                      .withCommand(
                                                                          "azurite-blob",
                                                                          "--blobHost",
                                                                          "0.0.0.0",
                                                                          "--blobPort",
                                                                          "10000",
                                                                          "--disableProductStyleUrl",
                                                                          "--loose",
                                                                          "--skipApiVersionCheck")
                                                                      .waitingFor(
                                                                          Wait.forListeningPort()
                                                                              .withStartupTimeout(Duration.ofMinutes(2)));

        kafka.start();
        azurite.start();
        connect = createConnectContainer(pluginRoot);
        Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);

        BlobServiceClient blobService =
            new BlobServiceClientBuilder()
                                          .endpoint(
                                              "http://"
                                                  + azurite.getHost()
                                                  + ":"
                                                  + azurite.getMappedPort(10000)
                                                  + "/"
                                                  + ACCOUNT_NAME)
                                          .credential(new StorageSharedKeyCredential(ACCOUNT_NAME, ACCOUNT_KEY))
                                          .buildClient();
        blobContainer = blobService.getBlobContainerClient(CONTAINER_NAME);

        writeJson(
            evidenceRoot.resolve("environment/plugin-discovery.json"),
            JSON.readTree(get("/connector-plugins")));
        assertTrue(
            get("/connector-plugins").contains(connectorClass()), "plugin was not discovered");
        writeEnvironmentEvidence(runtimeProfile, pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        if (connect != null) {
            if (!Files.exists(evidenceRoot.resolve("environment/connect-worker.log"))) {
                writeText(
                    evidenceRoot.resolve("environment/connect-worker.log"),
                    redact(connect.getLogs()));
            }
            connect.stop();
            cleanupEvents.add("connect: stopped and removed");
        }
        if (azurite != null) {
            writeText(evidenceRoot.resolve("environment/azurite.log"), redact(azurite.getLogs()));
            azurite.stop();
            cleanupEvents.add("azurite: stopped and removed");
        }
        if (kafka != null) {
            writeText(evidenceRoot.resolve("environment/kafka.log"), redact(kafka.getLogs()));
            kafka.stop();
            cleanupEvents.add("kafka: stopped and removed");
        }
        if (network != null) {
            network.close();
            cleanupEvents.add("network: removed");
        }
        if (extractionRoot != null) {
            deleteRecursively(extractionRoot);
            cleanupEvents.add("temporary plugin extraction: removed");
        }
        if (evidenceRoot != null) {
            writeJson(
                evidenceRoot.resolve("environment/cleanup.json"),
                Map.of("completed_at", Instant.now().toString(), "events", cleanupEvents));
        }
    }

    @Test
    @Order(1)
    void writesOrderedByteArrayBatchToAzureBlob() throws Exception {
        createTopic(TOPIC, 1);
        Map<String, String> config = connectorConfig(TOPIC, 3);
        String createResponse =
            post("/connectors", Map.of("name", CONNECTOR_NAME, "config", config));
        writeJson(
            scenarioPath("azure-basic-write", "connector-create.json"),
            JSON.readTree(redact(createResponse)));

        JsonNode runningStatus =
            awaitValue(
                "connector and task RUNNING",
                this::connectorStatusOrFail,
                status ->
                    status != null
                        && "RUNNING"
                                .equals(
                                    status.path("connector")
                                          .path("state")
                                          .asText())
                        && status.path("tasks").size() == 1
                        && "RUNNING"
                                .equals(
                                    status.path("tasks")
                                          .get(0)
                                          .path("state")
                                          .asText()));
        writeJson(scenarioPath("azure-basic-write", "connect-status.json"), runningStatus);

        List<String> expectedRecords = List.of("alpha", "beta", "gamma");
        produce(TOPIC, expectedRecords);
        List<String> blobNames =
            awaitValue(
                "one committed blob",
                this::listBlobNames,
                names -> names.size() == 1 && names.get(0).contains("+0+0000000000"));
        byte[] payload = blobContainer.getBlobClient(blobNames.get(0)).downloadContent().toBytes();
        List<String> actualRecords;
        try (Stream<String> lines = new String(payload, UTF_8).lines()) {
            actualRecords = lines.toList();
        }

        assertEquals(
            expectedRecords,
            actualRecords,
            "blob records must preserve partition order and value bytes");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scenario_id", "azure-basic-write");
        result.put("observed_at", Instant.now().toString());
        result.put("topic", TOPIC);
        result.put("blob_names", blobNames);
        result.put("expected_records", expectedRecords);
        result.put("actual_records", actualRecords);
        result.put("payload_base64", Base64.getEncoder().encodeToString(payload));
        result.put("assertion", "exact ordered UTF-8 record sequence");
        writeJson(scenarioPath("azure-basic-write", "result.json"), result);
    }

    @Test
    @Order(2)
    void assignsTwoPartitionsAcrossTasks() throws Exception {
        String id = "azure-task-assignment";
        String topic = id;
        String connector = id;
        runScenario(
            id,
            () -> {
                createTopic(topic, 2);
                Map<String, String> config = connectorConfig(topic, 1);
                config.put("tasks.max", "2");
                startConnector(id, connector, config, 2);
                produce(topic, 0, List.of("partition-zero"));
                produce(topic, 1, List.of("partition-one"));
                List<String> names =
                    awaitValue(
                        "two partition blobs",
                        () -> listBlobNames(topic),
                        n -> n.size() == 2);
                assertTrue(names.stream().anyMatch(n -> n.contains("partition=0")));
                assertTrue(names.stream().anyMatch(n -> n.contains("partition=1")));
                writeResult(
                    id,
                    Map.of(
                        "blob_names",
                        names,
                        "records",
                        readRecords(names),
                        "task_count",
                        2));
            });
    }

    @Test
    @Order(3)
    void recoversCommittedOffsetsAfterTaskRestart() throws Exception {
        String id = "azure-offset-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                startConnector(id, id, connectorConfig(id, 1), 1);
                produce(id, 0, List.of("before-restart"));
                awaitValue("first blob", () -> listBlobNames(id), n -> n.size() == 1);
                post("/connectors/" + id + "/tasks/0/restart", Map.of());
                awaitRunning(id, id, 1);
                produce(id, 0, List.of("after-restart"));
                List<String> names =
                    awaitValue("second blob", () -> listBlobNames(id), n -> n.size() == 2);
                assertEquals(List.of("before-restart", "after-restart"), readRecords(names));
                writeResult(id, Map.of("blob_names", names, "records", readRecords(names)));
            });
    }

    @Test
    @Order(4)
    void preservesOrderWithinKafkaPartition() throws Exception {
        String id = "azure-delivery-ordering";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                startConnector(id, id, connectorConfig(id, 3), 1);
                List<String> expected = List.of("first", "second", "third");
                produce(id, 0, expected);
                List<String> names =
                    awaitValue("ordered blob", () -> listBlobNames(id), n -> n.size() == 1);
                assertEquals(expected, readRecords(names));
                writeResult(id, Map.of("blob_names", names, "records", readRecords(names)));
            });
    }

    @Test
    @Order(5)
    void sendsMalformedJsonToDeadLetterQueue() throws Exception {
        String id = "azure-error-retry-dlq";
        runScenario(
            id,
            () -> {
                String dlq = id + "-dlq";
                createTopic(id, 1);
                createTopic(dlq, 1);
                Map<String, String> config = connectorConfig(id, 1);
                config.put("format.class", formatClass("json.JsonFormat"));
                config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
                config.put("value.converter.schemas.enable", "false");
                config.put("errors.tolerance", "all");
                config.put("errors.deadletterqueue.topic.name", dlq);
                config.put("errors.deadletterqueue.context.headers.enable", "true");
                startConnector(id, id, config, 1);
                produce(id, 0, List.of("{invalid-json", "{\"id\":1}"));
                List<String> names =
                    awaitValue(
                        "valid JSON blob", () -> listBlobNames(id), n -> n.size() == 1);
                List<String> dlqRecords = consumeValues(dlq, 1);
                String blobPayload = readBlob(names.get(0));
                assertEquals("{invalid-json", dlqRecords.get(0));
                assertTrue(blobPayload.contains("\"id\""));
                writeResult(
                    id,
                    Map.of(
                        "blob_names", names,
                        "blob_payload", blobPayload,
                        "dlq_records", dlqRecords));
            });
    }

    @Test
    @Order(6)
    void flushesOnlyAtConfiguredBatchSize() throws Exception {
        String id = "azure-batching-backpressure";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                startConnector(id, id, connectorConfig(id, 3), 1);
                produce(id, 0, List.of("one", "two"));
                Thread.sleep(2000);
                List<String> partialBlobNames = listBlobNames(id);
                assertTrue(
                    partialBlobNames.isEmpty(), "partial batch should remain uncommitted");
                produce(id, 0, List.of("three"));
                List<String> names =
                    awaitValue(
                        "full batch blob", () -> listBlobNames(id), n -> n.size() == 1);
                assertEquals(List.of("one", "two", "three"), readRecords(names));
                writeResult(
                    id,
                    Map.of(
                        "blob_names", names,
                        "blob_names_before_threshold", partialBlobNames,
                        "records", readRecords(names)));
            });
    }

    @Test
    @Order(7)
    void writesRecordsWithEvolvingSchemas() throws Exception {
        String id = "azure-schema-evolution";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                Map<String, String> config = connectorConfig(id, 1);
                config.put("format.class", formatClass("json.JsonFormat"));
                config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
                config.put("value.converter.schemas.enable", "true");
                startConnector(id, id, config, 1);
                String v1 =
                    "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"field\":\"id\",\"type\":\"int32\"}],"
                        + "\"optional\":false,\"name\":\"Fixture\",\"version\":1},\"payload\":{\"id\":1}}";
                String v2 =
                    "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"field\":\"id\",\"type\":\"int32\"},"
                        + "{\"field\":\"label\",\"type\":\"string\",\"optional\":true}],"
                        + "\"optional\":false,\"name\":\"Fixture\",\"version\":2},"
                        + "\"payload\":{\"id\":2,\"label\":\"new\"}}";
                produce(id, 0, List.of(v1, v2));
                List<String> names =
                    awaitValue(
                        "two schema blobs",
                        () -> listBlobNames(id),
                        n -> n.size() == 2);
                assertTrue(readRecords(names).stream().anyMatch(r -> r.contains("\"label\"")));
                writeResult(id, Map.of("blob_names", names, "records", readRecords(names)));
            });
    }

    @Test
    @Order(8)
    void exposesOperationalStatusAndLogs() throws Exception {
        String id = "azure-observability-operations";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                JsonNode status = startConnector(id, id, connectorConfig(id, 1), 1);
                produce(id, 0, List.of("observable"));
                List<String> names =
                    awaitValue(
                        "observable blob", () -> listBlobNames(id), n -> n.size() == 1);
                assertTrue(connect.getLogs().contains(id));
                writeResult(
                    id,
                    Map.of(
                        "status",
                        status,
                        "blob_names",
                        names,
                        "records",
                        readRecords(names),
                        "worker_log_contains_connector",
                        true));
            });
    }

    @Test
    @Order(9)
    void resumesAfterAzuriteOutage() throws Exception {
        String id = "azure-external-system-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                Map<String, String> config = connectorConfig(id, 1);
                config.put("azblob.retry.retries", "10");
                config.put("azblob.retry.backoff.ms", "500");
                startConnector(id, id, config, 1);
                Instant faultStartedAt = Instant.now();
                pauseContainer(azurite);
                try {
                    produce(id, 0, List.of("after-outage"));
                    Thread.sleep(1500);
                } finally {
                    unpauseContainer(azurite);
                }
                Instant faultEndedAt = Instant.now();
                List<String> names =
                    awaitValue(
                        "blob after Azurite recovery",
                        () -> listBlobNames(id),
                        n -> n.size() == 1);
                assertEquals(List.of("after-outage"), readRecords(names));
                writeResult(
                    id,
                    Map.of(
                        "blob_names", names,
                        "records", readRecords(names),
                        "fault", "Azurite paused then unpaused",
                        "fault_started_at", faultStartedAt.toString(),
                        "fault_ended_at", faultEndedAt.toString()));
            });
    }

    @Test
    @Order(10)
    void resumesAfterConnectWorkerRestart() throws Exception {
        String id = "azure-connect-worker-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                startConnector(id, id, connectorConfig(id, 1), 1);
                produce(id, 0, List.of("before-worker-restart"));
                awaitValue("first worker blob", () -> listBlobNames(id), n -> n.size() == 1);
                Instant faultStartedAt = Instant.now();
                DockerClientFactory.instance()
                                   .client()
                                   .restartContainerCmd(connect.getContainerId())
                                   .exec();
                http = newHttpClient();
                refreshConnectBaseUrl();
                awaitRunning(id, id, 1);
                Instant faultEndedAt = Instant.now();
                produce(id, 0, List.of("after-worker-restart"));
                List<String> names =
                    awaitValue(
                        "second worker blob",
                        () -> listBlobNames(id),
                        n -> n.size() == 2);
                assertEquals(
                    List.of("before-worker-restart", "after-worker-restart"),
                    readRecords(names));
                writeResult(
                    id,
                    Map.of(
                        "blob_names", names,
                        "records", readRecords(names),
                        "fault", "Connect container restarted",
                        "fault_started_at", faultStartedAt.toString(),
                        "fault_ended_at", faultEndedAt.toString()));
            });
    }

    @Test
    @Order(11)
    void resumesAfterKafkaOutage() throws Exception {
        String id = "azure-kafka-recovery";
        runScenario(
            id,
            () -> {
                createTopic(id, 1);
                startConnector(id, id, connectorConfig(id, 1), 1);
                Instant faultStartedAt = Instant.now();
                pauseContainer(kafka);
                try {
                    Thread.sleep(2000);
                } finally {
                    unpauseContainer(kafka);
                }
                Instant faultEndedAt = Instant.now();
                produce(id, 0, List.of("after-kafka-outage"));
                List<String> names =
                    awaitValue(
                        "blob after Kafka recovery",
                        () -> listBlobNames(id),
                        n -> n.size() == 1);
                assertEquals(List.of("after-kafka-outage"), readRecords(names));
                writeResult(
                    id,
                    Map.of(
                        "blob_names", names,
                        "records", readRecords(names),
                        "fault", "Kafka container paused then unpaused",
                        "fault_started_at", faultStartedAt.toString(),
                        "fault_ended_at", faultEndedAt.toString()));
            });
    }

    private JsonNode startConnector(
        String scenarioId, String connectorName, Map<String, String> config, int expectedTasks)
        throws Exception {
        String response = post("/connectors", Map.of("name", connectorName, "config", config));
        writeJson(
            scenarioPath(scenarioId, "connector-create.json"), JSON.readTree(redact(response)));
        return awaitRunning(scenarioId, connectorName, expectedTasks);
    }

    private JsonNode awaitRunning(String scenarioId, String connectorName, int expectedTasks)
        throws Exception {
        JsonNode status =
            awaitValue(
                connectorName + " and " + expectedTasks + " tasks RUNNING",
                () -> getJsonQuietly("/connectors/" + connectorName + "/status"),
                value -> {
                    if (value == null
                        || !"RUNNING"
                                 .equals(
                                     value.path("connector")
                                          .path("state")
                                          .asText())) {
                        return false;
                    }
                    if (value.path("tasks").size() != expectedTasks) {
                        return false;
                    }
                    for (JsonNode task : value.path("tasks")) {
                        if (!"RUNNING".equals(task.path("state").asText())) {
                            return false;
                        }
                    }
                    return true;
                });
        writeJson(scenarioPath(scenarioId, "connect-status.json"), status);
        return status;
    }

    private void runScenario(String scenarioId, CheckedRunnable body) throws Exception {
        Instant started = Instant.now();
        try {
            body.run();
        } catch (Throwable failure) {
            StringWriter trace = new StringWriter();
            failure.printStackTrace(new PrintWriter(trace));
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("scenario_id", scenarioId);
            details.put("failed_at", Instant.now().toString());
            details.put("exception", failure.toString());
            details.put("stack_trace", trace.toString());
            details.put("connect_base_url", connectBaseUrl);
            details.put("last_rest_failure", lastRestFailure);
            details.put("connect_status", getJsonQuietly("/connectors/" + scenarioId + "/status"));
            writeJson(scenarioPath(scenarioId, "failure.json"), details);
            if (failure instanceof Exception exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new AssertionError(failure);
        } finally {
            try {
                deleteConnector(scenarioId);
            } catch (Exception failure) {
                failure.printStackTrace(System.err);
            }
            writeJson(
                scenarioPath(scenarioId, "timeline.json"),
                Map.of("started_at", started.toString(), "ended_at", Instant.now().toString()));
        }
    }

    private void writeResult(String scenarioId, Map<String, ?> observations) throws IOException {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scenario_id", scenarioId);
        result.put("observed_at", Instant.now().toString());
        result.putAll(observations);
        writeJson(scenarioPath(scenarioId, "result.json"), result);
    }

    private List<String> listBlobNames(String topic) {
        String prefix = "topics/" + topic + "/";
        return listBlobNames().stream().filter(name -> name.startsWith(prefix)).toList();
    }

    private String readBlob(String name) {
        return new String(blobContainer.getBlobClient(name).downloadContent().toBytes(), UTF_8);
    }

    private List<String> readRecords(List<String> names) {
        List<String> records = new ArrayList<>();
        for (String name : names) {
            readBlob(name).lines().forEach(records::add);
        }
        return records;
    }

    private void produce(String topic, int partition, List<String> records) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        properties.put("key.serializer", ByteArraySerializer.class.getName());
        properties.put("value.serializer", ByteArraySerializer.class.getName());
        properties.put("acks", "all");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(properties)) {
            for (int index = 0; index < records.size(); index++) {
                producer.send(
                    new ProducerRecord<>(
                        topic,
                        partition,
                        ("key-" + index).getBytes(UTF_8),
                        records.get(index).getBytes(UTF_8)))
                        .get(30, TimeUnit.SECONDS);
            }
            producer.flush();
        }
    }

    private List<String> consumeValues(String topic, int expected) throws Exception {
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
        List<String> values = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
            while (values.size() < expected && Instant.now().isBefore(deadline)) {
                consumer.poll(Duration.ofSeconds(1))
                        .forEach(record -> values.add(new String(record.value(), UTF_8)));
            }
        }
        assertEquals(expected, values.size(), "expected DLQ records");
        return values;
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

    private void deleteConnector(String connectorName) throws Exception {
        HttpRequest request =
            HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + connectorName))
                       .timeout(Duration.ofSeconds(30))
                       .DELETE()
                       .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 404
            && (response.statusCode() < 200 || response.statusCode() >= 300)) {
            throw new IOException(
                "Connect DELETE returned "
                    + response.statusCode()
                    + ": "
                    + redact(response.body()));
        }
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }

    private GenericContainer<?> createConnectContainer(Path pluginRoot) throws IOException {
        String workerProperties =
            String.join(
                "\n",
                "bootstrap.servers=kafka:19092",
                "group.id=azure-evaluate-connect",
                "key.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "value.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "config.storage.topic=azure-evaluate-configs",
                "offset.storage.topic=azure-evaluate-offsets",
                "status.storage.topic=azure-evaluate-status",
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
                                                                                  .withEnv(
                                                                                      "KAFKA_OPTS",
                                                                                      "--add-opens=java.base/java.util=ALL-UNNAMED "
                                                                                          + "--add-opens=java.base/java.lang=ALL-UNNAMED")
                                                                                  .withCopyFileToContainer(
                                                                                      MountableFile.forHostPath(pluginRoot),
                                                                                      "/opt/connectors/azure-blob")
                                                                                  .withCopyToContainer(
                                                                                      Transferable.of(workerProperties.getBytes(UTF_8),
                                                                                          0644),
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

    private Map<String, String> connectorConfig(String topic, int flushSize) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("connector.class", connectorClass());
        config.put("tasks.max", "1");
        config.put("topics", topic);
        config.put("flush.size", Integer.toString(flushSize));
        config.put("azblob.account.name", ACCOUNT_NAME);
        config.put("azblob.account.key", ACCOUNT_KEY);
        config.put("azblob.container.name", CONTAINER_NAME);
        config.put("store.url", "http://azurite:10000/" + ACCOUNT_NAME);
        config.put("format.class", formatClass("bytearray.ByteArrayFormat"));
        config.put("format.bytearray.extension", ".txt");
        config.put("format.bytearray.separator", "\n");
        config.put("schema.compatibility", "NONE");
        config.put("behavior.on.null.values", "IGNORE");
        config.put("errors.log.enable", "true");
        config.put("errors.log.include.messages", "false");
        return config;
    }

    private String connectorClass() {
        return REWRITTEN_CONNECTOR_CLASS;
    }

    private String formatClass(String format) {
        return "io.automq.connect.azure.storage.format." + format;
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

    private void produce(String topic, List<String> records) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        properties.put("key.serializer", ByteArraySerializer.class.getName());
        properties.put("value.serializer", ByteArraySerializer.class.getName());
        properties.put("acks", "all");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(properties)) {
            for (int index = 0; index < records.size(); index++) {
                producer.send(
                    new ProducerRecord<>(
                        topic,
                        0,
                        ("key-" + index).getBytes(UTF_8),
                        records.get(index).getBytes(UTF_8)))
                        .get(30, TimeUnit.SECONDS);
            }
            producer.flush();
        }
    }

    private List<String> listBlobNames() {
        if (!blobContainer.exists()) {
            return List.of();
        }
        List<String> names = new ArrayList<>();
        blobContainer.listBlobs().forEach(item -> names.add(item.getName()));
        names.sort(String::compareTo);
        return names;
    }

    private String get(String path) throws Exception {
        HttpRequest request =
            HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                       .timeout(Duration.ofSeconds(20))
                       .GET()
                       .build();
        return send(request);
    }

    private JsonNode getJsonQuietly(String path) {
        try {
            JsonNode value = JSON.readTree(get(path));
            lastRestFailure = null;
            return value;
        } catch (Exception failure) {
            lastRestFailure = failure.toString();
            return null;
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
            throw new IllegalStateException("Connect REST port 8083 is not mapped after restart");
        }
        connectBaseUrl = "http://127.0.0.1:" + bindings[0].getHostPortSpec();
    }

    private JsonNode connectorStatusOrFail() {
        JsonNode status = getJsonQuietly("/connectors/" + CONNECTOR_NAME + "/status");
        boolean connectorFailed =
            status != null && "FAILED".equals(status.path("connector").path("state").asText());
        boolean taskFailed = false;
        if (status != null && status.path("tasks").isArray()) {
            for (JsonNode task : status.path("tasks")) {
                if ("FAILED".equals(task.path("state").asText())) {
                    taskFailed = true;
                    break;
                }
            }
        }
        if (connectorFailed || taskFailed) {
            try {
                writeJson(scenarioPath("azure-basic-write", "connect-status.json"), status);
            } catch (IOException failure) {
                AssertionError assertion =
                    new AssertionError(
                        "Connector failed and its status evidence could not be written");
                assertion.initCause(failure);
                throw assertion;
            }
            throw new AssertionError("Connector entered FAILED state: " + status);
        }
        return status;
    }

    private synchronized void appendConnectLog(OutputFrame frame) {
        if (evidenceRoot == null || frame == null) {
            return;
        }
        try {
            Path log = evidenceRoot.resolve("environment/connect-worker.log");
            Files.createDirectories(log.getParent());
            Files.writeString(
                log,
                redact(frame.getUtf8String()),
                UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
        } catch (IOException failure) {
            failure.printStackTrace(System.err);
        }
    }

    private String post(String path, Object body) throws Exception {
        String json = JSON.writeValueAsString(body);
        HttpRequest request =
            HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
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
                "Connect REST "
                    + request.method()
                    + " "
                    + request.uri().getPath()
                    + " returned "
                    + response.statusCode()
                    + ": "
                    + redact(response.body()));
        }
        return response.body();
    }

    private void writeEnvironmentEvidence(String profile, Path pluginZip) throws Exception {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("profile", profile);
        runtime.put("kafka_image", "apache/kafka:3.9.1");
        runtime.put("connect_image", "apache/kafka:3.9.1");
        runtime.put("azurite_image", "mcr.microsoft.com/azure-storage/azurite:3.35.0");
        runtime.put("plugin_zip", pluginZip.toString());
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("azurite_container_id", azurite.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);

        GenericContainer.ExecResult version =
            connect.execInContainer("bash", "-c", "connect-distributed --version 2>&1 || true");
        writeText(
            evidenceRoot.resolve("environment/connect-version.txt"),
            "exit_code="
                + version.getExitCode()
                + "\n"
                + redact(version.getStdout() + version.getStderr()));
    }

    private static String sha256(Path path) throws Exception {
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[64 * 1024];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                digest.update(buffer, 0, read);
            }
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private Path scenarioPath(String scenarioId, String fileName) {
        return evidenceRoot.resolve("scenarios").resolve(scenarioId).resolve(fileName);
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
        if (value.isEmpty()) {
            throw new IllegalArgumentException("Missing required system property: " + name);
        }
        return value;
    }

    private static HttpClient newHttpClient() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    private static String redact(String value) {
        return value == null ? "" : value.replace(ACCOUNT_KEY, "[REDACTED_ACCOUNT_KEY]");
    }

    private static void writeText(Path path, String value) throws IOException {
        Files.createDirectories(path.getParent());
        Files.writeString(path, value, UTF_8);
    }

    private static void writeJson(Path path, Object value) throws IOException {
        Files.createDirectories(path.getParent());
        JSON.writeValue(path.toFile(), value);
    }

    private static <T> T awaitValue(
        String description, Supplier<T> supplier, java.util.function.Predicate<T> predicate)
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
        AssertionError timeout =
            new AssertionError("Timed out waiting for " + description + "; last value=" + last);
        if (lastFailure != null) {
            timeout.initCause(lastFailure);
        }
        throw timeout;
    }

    private static void deleteRecursively(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }
}
