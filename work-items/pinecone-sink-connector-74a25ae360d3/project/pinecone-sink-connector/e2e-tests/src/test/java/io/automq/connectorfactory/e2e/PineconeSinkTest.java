package io.automq.connectorfactory.e2e;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.util.JsonFormat;
import io.grpc.Status;
import io.pinecone.proto.Vector;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(OrderAnnotation.class)
class PineconeSinkTest {
    private static final String CONNECTOR = "io.automq.connect.pinecone.PineconeSinkConnector";
    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";
    private static final String TRUST_PATH = "/tmp/pinecone-fixture-trust.jks";
    private static final Duration WAIT = Duration.ofSeconds(45);
    private static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .version(HttpClient.Version.HTTP_1_1)
                    .build();
    private final List<String> cleanup = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> connect;
    private PineconeFixture fixture;
    private AzureEmbeddingFixture azure;
    private Path temporary;
    private Path evidence;

    @BeforeAll
    void start() throws Exception {
        String profile = property("connector.runtime.profile");
        assertEquals("rewritten", profile, "unknown runtime profile");
        Path zip = Path.of(property("connector.plugin.zip"));
        assertTrue(zip.isAbsolute() && Files.isRegularFile(zip));
        String evidenceOverride = System.getProperty("connector.evidence.dir");
        evidence =
                evidenceOverride == null || evidenceOverride.isBlank()
                        ? Path.of("target", "connector-evidence")
                        : Path.of(evidenceOverride);
        temporary = Files.createTempDirectory("pinecone-baseline-");
        Path plugin = temporary.resolve("plugin");
        unpack(zip, plugin);

        Path fixturePath = temporary.resolve("fixture");
        fixture = new PineconeFixture(fixturePath);
        fixture.start();
        azure = new AzureEmbeddingFixture(fixturePath);
        azure.start();
        Testcontainers.exposeHostPorts(fixture.port(), azure.port());
        network = Network.newNetwork();
        kafka =
                new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("kafka")
                        .withListener("kafka:19092");
        kafka.start();
        Path probe = temporary.resolve("JmxProbe.class");
        try (var code = JmxProbe.class.getResourceAsStream("JmxProbe.class")) {
            Files.copy(code, probe);
        }
        connect = worker(plugin, probe);
        connect.start();
        JsonNode plugins = get("/connector-plugins");
        write("environment/plugin-discovery.json", plugins);
        assertTrue(plugins.toString().contains(CONNECTOR), plugins::toString);
        write("environment/connect-version.json", get("/"));
        write(
                "environment/connect-config.json",
                get("/connector-plugins/" + CONNECTOR + "/config"));
        write(
                "environment/container-images.json",
                Map.of(
                        "profile",
                        profile,
                        "kafka",
                        kafka.getDockerImageName(),
                        "connect",
                        connect.getDockerImageName(),
                        "external",
                        "local Pinecone TLS gRPC and Azure OpenAI HTTPS fixtures",
                        "kafka_container_id",
                        kafka.getContainerId(),
                        "connect_container_id",
                        connect.getContainerId(),
                        "network_id",
                        network.getId()));
        jmx("before-connectors");
    }

    @AfterAll
    void stop() throws Exception {
        List<Exception> errors = new ArrayList<>();
        clean(
                "Connect container",
                errors,
                () -> {
                    if (connect != null) {
                        try {
                            text("environment/connect-worker.log", connect.getLogs());
                        } finally {
                            connect.stop();
                        }
                    }
                });
        clean(
                "Kafka container",
                errors,
                () -> {
                    if (kafka != null) {
                        try {
                            text("environment/kafka.log", kafka.getLogs());
                        } finally {
                            kafka.stop();
                        }
                    }
                });
        clean(
                "Testcontainers network",
                errors,
                () -> {
                    if (network != null) network.close();
                });
        clean(
                "Azure HTTPS fixture",
                errors,
                () -> {
                    if (azure != null) azure.close();
                });
        clean(
                "Pinecone gRPC fixture",
                errors,
                () -> {
                    if (fixture != null) fixture.close();
                });
        clean(
                "temporary files",
                errors,
                () -> {
                    if (temporary != null) {
                        try (var files = Files.walk(temporary)) {
                            for (Path path : files.sorted(Comparator.reverseOrder()).toList()) {
                                Files.delete(path);
                            }
                        }
                    }
                });
        if (evidence != null) {
            write("environment/cleanup.json", cleanup);
        }
        if (!errors.isEmpty()) {
            IOException failure = new IOException("Failed to clean up baseline resources");
            errors.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    @Order(1)
    @Test
    void mapsJsonVector() throws Exception {
        String id = "map-json-vector";
        provision(id, 1, Map.of());
        try {
            String input =
                    """
          {"id":"vector-a","values":[0.25,-0.5],"metadata":{"category":"sample"}}
          """;
            produce(id, 0, "ignored-key", input);
            Vector v = awaitVector(id, "vector-a");
            assertEquals(List.of(0.25f, -0.5f), v.getValuesList());
            assertEquals("sample", v.getMetadata().getFieldsOrThrow("category").getStringValue());
            assertTrue(fixture.calls(id).stream().allMatch(PineconeFixture.Call::authenticated));
            record(
                    id,
                    Map.of(
                            "input",
                            JSON.readTree(input),
                            "key",
                            "ignored-key",
                            "sent_header",
                            "baseline-header"));
        } finally {
            delete(id);
        }
    }

    @Order(2)
    @Test
    void assignsTwoTasks() throws Exception {
        String id = "assign-two-tasks";
        provision(id, 2, Map.of("tasks.max", "2"));
        try {
            produce(id, 0, "p0", vector("p0", 1));
            produce(id, 1, "p1", vector("p1", 2));
            awaitVector(id, "p0");
            awaitVector(id, "p1");
            record(
                    id,
                    Map.of(
                            "expected_partitions",
                            2,
                            "connector_tasks",
                            get("/connectors/" + id + "/tasks").size()));
        } finally {
            delete(id);
        }
    }

    @Order(3)
    @Test
    void resumesFromCommittedOffsetAfterPause() throws Exception {
        String id = "resume-committed-offset";
        provision(id, 1, Map.of());
        try {
            produce(id, 0, "before", vector("before", 1));
            awaitVector(id, "before");
            await("first committed offset", () -> offset(id, 0) == 1);
            put("/connectors/" + id + "/pause", null);
            await(
                    "paused task",
                    () -> status(id).path("tasks").path(0).path("state").asText().equals("PAUSED"));
            produce(id, 0, "after", vector("after", 2));
            assertFalse(fixture.vectors(id).containsKey("after"));
            put("/connectors/" + id + "/resume", null);
            awaitVector(id, "after");
            await("second committed offset", () -> offset(id, 0) == 2);
            assertEquals(List.of("before", "after"), vectorOrder(id));
            record(id, Map.of("committed_offsets", List.of(1, 2), "record_ids", vectorOrder(id)));
        } finally {
            delete(id);
        }
    }

    @Order(4)
    @Test
    void preservesSinglePartitionOrderForUpserts() throws Exception {
        String id = "ordered-overwrite";
        provision(id, 1, Map.of());
        try {
            produce(id, 0, "old", vector("same-id", 1));
            produce(id, 0, "new", vector("same-id", 2));
            await(
                    "ordered updates",
                    () ->
                            fixture.calls(id).stream()
                                            .mapToInt(call -> call.request().getVectorsCount())
                                            .sum()
                                    == 2);
            await(
                    "final value",
                    () ->
                            fixture.vectors(id).containsKey("same-id")
                                    && fixture.vectors(id).get("same-id").getValues(0) == 2f);
            List<Float> values =
                    fixture.calls(id).stream()
                            .flatMap(call -> call.request().getVectorsList().stream())
                            .map(v -> v.getValues(0))
                            .toList();
            assertEquals(List.of(1f, 2f), values);
            record(id, Map.of("upsert_order", values, "final", values.get(1)));
        } finally {
            delete(id);
        }
    }

    @Order(5)
    @Test
    void surfacesUnavailableWithFailMode() throws Exception {
        String id = "unavailable-fail";
        provision(id, 1, Map.of("behavior.on.error", "fail"));
        try {
            fixture.failNext(id, 1);
            produce(id, 0, "fail", vector("rpc-fails", 1));
            await("task failure", () -> taskState(id).equals("FAILED"));
            assertEquals(
                    List.of(Status.Code.UNAVAILABLE),
                    fixture.calls(id).stream().map(PineconeFixture.Call::status).toList());
            assertTrue(fixture.vectors(id).isEmpty());
            jmx("after-rpc-failure");
            record(id, Map.of("offset", offset(id, 0), "task_state", taskState(id)));
        } finally {
            delete(id);
        }
    }

    @Order(6)
    @Test
    void waitsForSlowUpsertBeforeCommitting() throws Exception {
        String id = "slow-upsert-backpressure";
        provision(id, 1, Map.of("consumer.override.max.poll.records", "2"));
        try {
            fixture.delay(id, Duration.ofMillis(2600));
            put("/connectors/" + id + "/pause", null);
            await("paused task", () -> taskState(id).equals("PAUSED"));
            for (int i = 0; i < 6; i++) {
                produce(id, 0, "slow-" + i, vector("slow-" + i, i));
            }
            put("/connectors/" + id + "/resume", null);
            jmx("slow-upsert-start");
            long offsetDuringDelay = offset(id, 0);
            await("all delayed upserts", () -> fixture.vectors(id).size() == 6);
            await("delayed offsets committed", () -> offset(id, 0) == 6);
            var calls = fixture.calls(id);
            assertTrue(calls.stream().allMatch(call -> call.request().getVectorsCount() <= 2));
            assertTrue(calls.stream().anyMatch(call -> call.request().getVectorsCount() == 2));
            assertTrue(
                    calls.stream()
                            .allMatch(
                                    call ->
                                            Duration.between(call.receivedAt(), call.completedAt())
                                                            .toMillis()
                                                    >= 2400));
            assertTrue(offsetDuringDelay < 6);
            jmx("slow-upsert-finished");
            record(
                    id,
                    Map.of(
                            "initial_offset_sample",
                            offsetDuringDelay,
                            "final_offset",
                            6,
                            "batch_sizes",
                            calls.stream().map(call -> call.request().getVectorsCount()).toList()));
        } finally {
            delete(id);
        }
    }

    @Order(7)
    @Test
    void mapsTwoSchemaVersions() throws Exception {
        String id = "struct-schema-versions";
        provision(id, 1, Map.of("value.converter.schemas.enable", "true"));
        try {
            produce(id, 0, "v1", struct("struct-v1", 1));
            produce(id, 0, "v2", struct("struct-v2", 2));
            assertEquals(List.of(0.25f, -0.5f), awaitVector(id, "struct-v1").getValuesList());
            assertEquals(List.of(0.25f, -0.5f), awaitVector(id, "struct-v2").getValuesList());
            record(
                    id,
                    Map.of(
                            "inputs",
                            List.of(
                                    JSON.readTree(struct("struct-v1", 1)),
                                    JSON.readTree(struct("struct-v2", 2))),
                            "schema_versions",
                            List.of(1, 2)));
        } finally {
            delete(id);
        }
    }

    @Order(8)
    @Test
    void reportsRunningStatusWhileProcessing() throws Exception {
        String id = "worker-observability";
        provision(id, 1, Map.of());
        try {
            jmx("idle");
            for (int i = 0; i < 3; i++) {
                produce(id, 0, "metrics-" + i, vector("metrics-" + i, i));
            }
            await("three upserted vectors", () -> fixture.vectors(id).size() == 3);
            assertEquals("RUNNING", taskState(id));
            jmx("throughput");
            record(id, Map.of("worker_status", "RUNNING", "produced", 3));
        } finally {
            delete(id);
        }
    }

    @Order(9)
    @Test
    void restartsFailedTaskAfterEndpointRecovers() throws Exception {
        String id = "endpoint-recovery";
        provision(id, 1, Map.of("behavior.on.error", "fail"));
        try {
            fixture.failNext(id, 1);
            produce(id, 0, "failed-then-stored", vector("failed-then-stored", 1));
            await("task failure", () -> taskState(id).equals("FAILED"));
            JsonNode failed = status(id);
            Instant restarted = Instant.now();
            request("POST", "/connectors/" + id + "/tasks/0/restart", null);
            awaitVector(id, "failed-then-stored");
            assertEquals(
                    List.of(Status.Code.UNAVAILABLE, Status.Code.OK),
                    fixture.calls(id).stream().map(PineconeFixture.Call::status).toList());
            assertEquals("RUNNING", taskState(id));
            jmx("after-task-restart");
            record(
                    id,
                    Map.of("before_restart", failed, "restart_requested_at", restarted.toString()));
        } finally {
            delete(id);
        }
    }

    @Order(10)
    @Test
    void reconnectsAfterWorkerRestart() throws Exception {
        String id = "connect-worker-restart";
        provision(id, 1, Map.of());
        try {
            produce(id, 0, "before-worker", vector("before-worker", 1));
            awaitVector(id, "before-worker");
            await("offset committed", () -> offset(id, 0) == 1);
            var docker = DockerClientFactory.instance().client();
            docker.restartContainerCmd(connect.getContainerId()).withTimeout(5).exec();
            await(
                    "Connect task running after worker restart",
                    () -> taskState(id).equals("RUNNING"));
            produce(id, 0, "after-worker", vector("after-worker", 2));
            awaitVector(id, "after-worker");
            await("post-restart offset committed", () -> offset(id, 0) == 2);
            assertEquals(List.of("before-worker", "after-worker"), vectorOrder(id));
            record(id, Map.of("record_ids", vectorOrder(id), "committed_after_restart", 2));
        } finally {
            delete(id);
        }
    }

    @Order(11)
    @Test
    void reconnectsAfterBrokerInterruption() throws Exception {
        String id = "kafka-broker-recovery";
        provision(id, 1, Map.of());
        try {
            produce(id, 0, "before-kafka", vector("before-kafka", 1));
            awaitVector(id, "before-kafka");
            await("offset before failure", () -> offset(id, 0) == 1);
            var docker = DockerClientFactory.instance().client();
            Instant paused = Instant.now();
            docker.pauseContainerCmd(kafka.getContainerId()).exec();
            try {
                Thread.sleep(3000);
            } finally {
                docker.unpauseContainerCmd(kafka.getContainerId()).exec();
            }
            Instant unpaused = Instant.now();
            produce(id, 0, "after-kafka", vector("after-kafka", 2));
            awaitVector(id, "after-kafka");
            await("offset after broker recovery", () -> offset(id, 0) == 2);
            assertEquals(List.of("before-kafka", "after-kafka"), vectorOrder(id));
            record(
                    id,
                    Map.of(
                            "paused_at",
                            paused.toString(),
                            "resumed_at",
                            unpaused.toString(),
                            "record_ids",
                            vectorOrder(id),
                            "committed_after_resume",
                            2));
        } finally {
            delete(id);
        }
    }

    @Order(12)
    @Test
    void generatesEmbeddingsWithAzureFixture() throws Exception {
        String id = "azure-embeddings";
        provision(
                id,
                1,
                Map.of(
                        "pinecone.azure.openai",
                        "true",
                        "pinecone.openai.endpoint",
                        azure.endpoint(),
                        "pinecone.openai.api.key",
                        AzureEmbeddingFixture.API_KEY,
                        "pinecone.openai.deployment",
                        AzureEmbeddingFixture.DEPLOYMENT));
        try {
            String input =
                    """
          {"id":"embedded-a","text":"local fixture example","metadata":{"category":"embedding"}}
          """;
            produce(id, 0, "embedded-a", input);
            Vector vector = awaitVector(id, "embedded-a");
            assertEquals(AzureEmbeddingFixture.EMBEDDING, vector.getValuesList());
            assertEquals(
                    "embedding",
                    vector.getMetadata().getFieldsOrThrow("category").getStringValue());
            assertEquals(
                    "local fixture example",
                    vector.getMetadata().getFieldsOrThrow("text").getStringValue());
            assertEquals(
                    "embedded-a", vector.getMetadata().getFieldsOrThrow("id").getStringValue());
            await("Azure embeddings request", () -> azure.calls().size() == 1);
            var call = azure.calls().get(0);
            assertTrue(call.authenticated());
            assertEquals(200, call.status());
            assertEquals(1, call.input().size());
            assertEquals(JSON.readTree(input), JSON.readTree(call.input().get(0)));
            record(
                    id,
                    Map.of(
                            "azure_path",
                            call.path(),
                            "azure_api_version",
                            call.apiVersion(),
                            "azure_fixture_authenticated",
                            call.authenticated(),
                            "azure_input",
                            call.input()));
        } finally {
            delete(id);
        }
    }

    @Order(13)
    @Test
    void formatsStructForAzureEmbeddings() throws Exception {
        String id = "azure-struct-embeddings";
        int callsBefore = azure.calls().size();
        provision(
                id,
                1,
                Map.of(
                        "value.converter.schemas.enable",
                        "true",
                        "pinecone.azure.openai",
                        "true",
                        "pinecone.openai.endpoint",
                        azure.endpoint(),
                        "pinecone.openai.api.key",
                        AzureEmbeddingFixture.API_KEY,
                        "pinecone.openai.deployment",
                        AzureEmbeddingFixture.DEPLOYMENT));
        try {
            String input = struct("embedded-struct", 1);
            produce(id, 0, "struct-key", input);
            Vector result = awaitVector(id, "embedded-struct");
            assertEquals(AzureEmbeddingFixture.EMBEDDING, result.getValuesList());
            await("formatted Azure input", () -> azure.calls().size() == callsBefore + 1);
            var call = azure.calls().get(callsBefore);
            assertTrue(call.authenticated());
            assertEquals(200, call.status());
            JsonNode formatted = JSON.readTree(call.input().get(0));
            assertEquals(JSON.readTree(input).path("payload"), formatted.path("value"));
            assertEquals("struct-key", formatted.path("key").asText());
            assertEquals(id, formatted.path("topic").asText());
            assertEquals(0, formatted.path("partition").intValue());
            assertEquals(0, formatted.path("offset").longValue());
            assertTrue(formatted.path("timestamp").isIntegralNumber());
            record(
                    id,
                    Map.of(
                            "azure_formatted_input",
                            formatted,
                            "azure_path",
                            call.path(),
                            "azure_api_version",
                            call.apiVersion(),
                            "azure_fixture_authenticated",
                            call.authenticated()));
        } finally {
            delete(id);
        }
    }

    private GenericContainer<?> worker(Path plugin, Path probe) {
        var container = new GenericContainer<>(DockerImageName.parse(KAFKA_IMAGE))
            .withNetwork(network)
            .withNetworkAliases("connect")
            .withExposedPorts(8083)
            .withAccessToHost(true)
            .withCopyFileToContainer(
                    MountableFile.forHostPath(plugin), "/opt/plugins/pinecone")
            .withCopyFileToContainer(
                    MountableFile.forHostPath(fixture.trustStore()), TRUST_PATH)
            .withCopyFileToContainer(
                    MountableFile.forHostPath(probe),
                    "/tmp/" + JmxProbe.class.getName().replace('.', '/') + ".class")
            .withEnv(
                    "KAFKA_OPTS",
                    "-Djavax.net.ssl.trustStore="
                            + TRUST_PATH
                            + " -Djavax.net.ssl.trustStoreType=JKS -Djava.net.useSystemProxies=false"
                            + " -Djavax.net.ssl.trustStorePassword="
                            + PineconeFixture.TRUST_STORE_PASSWORD)
            .withEnv("NO_PROXY", "host.testcontainers.internal,localhost,127.0.0.1")
            .withEnv(
                "KAFKA_JMX_OPTS",
                "-Dcom.sun.management.jmxremote "
                        + "-Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false "
                        + "-Dcom.sun.management.jmxremote.port=9999 -Dcom.sun.management.jmxremote.rmi.port=9999 "
                        + "-Djava.rmi.server.hostname=127.0.0.1")
            .withStartupAttempts(1)
            .waitingFor(
                    Wait.forHttp("/connector-plugins")
                            .forStatusCode(200)
                            .withStartupTimeout(Duration.ofMinutes(3)));
        String config =
                """
        bootstrap.servers=kafka:19092
        group.id=pinecone-baseline-worker
        key.converter=org.apache.kafka.connect.storage.StringConverter
        value.converter=org.apache.kafka.connect.json.JsonConverter
        value.converter.schemas.enable=false
        config.storage.topic=pinecone-config
        offset.storage.topic=pinecone-offset
        status.storage.topic=pinecone-status
        config.storage.replication.factor=1
        offset.storage.replication.factor=1
        status.storage.replication.factor=1
        listeners=http://0.0.0.0:8083
        rest.advertised.host.name=connect
        plugin.path=/opt/plugins
        plugin.discovery=hybrid_warn
        connector.client.config.override.policy=All
        offset.flush.interval.ms=1000
        """;
        return container
                .withCopyToContainer(
                        Transferable.of(config.getBytes(UTF_8), 0644),
                        "/tmp/pinecone-connect.properties")
                .withCommand(
                        "/bin/bash",
                        "-c",
                        "exec /opt/kafka/bin/connect-distributed.sh /tmp/pinecone-connect.properties");
    }

    private void provision(String id, int partitions, Map<String, String> overrides)
            throws Exception {
        try (AdminClient admin = admin()) {
            admin.createTopics(List.of(new NewTopic(id, partitions, (short) 1)))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
        Map<String, String> cfg = new LinkedHashMap<>();
        cfg.put("connector.class", CONNECTOR);
        cfg.put("topics", id);
        cfg.put("tasks.max", "1");
        cfg.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        cfg.put("value.converter.schemas.enable", "false");
        cfg.put("pinecone.endpoint", "https://" + fixture.endpoint());
        cfg.put("pinecone.namespace", id);
        cfg.put("pinecone.api.key", PineconeFixture.API_KEY);
        cfg.put("pinecone.azure.openai", "false");
        cfg.put("consumer.override.auto.offset.reset", "earliest");
        cfg.putAll(overrides);
        put("/connectors/" + id + "/config", cfg);
        int taskCount = Integer.parseInt(cfg.get("tasks.max"));
        await(
                "running Connector and " + taskCount + " Task(s): " + id,
                () -> {
                    JsonNode status = status(id);
                    var tasks = status.path("tasks");
                    for (JsonNode task : tasks) {
                        if (task.path("state").asText().equals("FAILED")) {
                            throw new AssertionError(redact(status.toString()));
                        }
                    }
                    if (!status.path("connector").path("state").asText().equals("RUNNING")
                            || tasks.size() != taskCount) {
                        return false;
                    }
                    for (JsonNode task : tasks) {
                        if (!task.path("state").asText().equals("RUNNING")) {
                            return false;
                        }
                    }
                    return true;
                });
        write("scenarios/" + id + "/started.json", status(id));
    }

    private void produce(String topic, int partition, String key, String value) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", kafka.getBootstrapServers());
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("max.block.ms", "12000");
        try (var producer = new KafkaProducer<String, String>(props)) {
            var record = new ProducerRecord<>(topic, partition, key, value);
            record.headers().add(new RecordHeader("fixture", "baseline-header".getBytes(UTF_8)));
            var result = producer.send(record).get(15, TimeUnit.SECONDS);
            Path path = evidence.resolve("scenarios/" + topic + "/kafka-input.jsonl");
            Files.createDirectories(path.getParent());
            Files.writeString(
                    path,
                    JSON.writeValueAsString(
                                    Map.of(
                                            "topic",
                                            topic,
                                            "partition",
                                            partition,
                                            "offset",
                                            result.offset(),
                                            "key",
                                            key,
                                            "value",
                                            JSON.readTree(value)))
                            + "\n",
                    java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND);
        }
    }

    private Vector awaitVector(String namespace, String id) throws Exception {
        await(
                "upsert " + id + " in " + namespace,
                () -> fixture.vectors(namespace).containsKey(id));
        return fixture.vectors(namespace).get(id);
    }

    private long offset(String id, int partition) throws Exception {
        try (AdminClient admin = admin()) {
            var offsets =
                    admin.listConsumerGroupOffsets("connect-" + id)
                            .partitionsToOffsetAndMetadata()
                            .get(10, TimeUnit.SECONDS);
            var offset = offsets.get(new TopicPartition(id, partition));
            return offset == null ? -1 : offset.offset();
        }
    }

    private AdminClient admin() {
        return AdminClient.create(
                Map.of(
                        "bootstrap.servers",
                        kafka.getBootstrapServers(),
                        "request.timeout.ms",
                        5000,
                        "default.api.timeout.ms",
                        10000));
    }

    private List<String> vectorOrder(String namespace) {
        return fixture.calls(namespace).stream()
                .filter(call -> call.status() == Status.Code.OK)
                .flatMap(call -> call.request().getVectorsList().stream())
                .map(Vector::getId)
                .toList();
    }

    private void record(String id, Object detail) throws Exception {
        var calls = new ArrayList<Map<String, Object>>();
        for (var call : fixture.calls(id)) {
            calls.add(
                    Map.of(
                            "sequence",
                            call.sequence(),
                            "received_at",
                            call.receivedAt().toString(),
                            "completed_at",
                            call.completedAt().toString(),
                            "status",
                            call.status().name(),
                            "authenticated",
                            call.authenticated(),
                            "request",
                            JSON.readTree(JsonFormat.printer().print(call.request()))));
        }
        Map<String, JsonNode> stored = new LinkedHashMap<>();
        for (var entry : fixture.vectors(id).entrySet()) {
            stored.put(entry.getKey(), JSON.readTree(JsonFormat.printer().print(entry.getValue())));
        }
        write(
                "scenarios/" + id + "/result.json",
                Map.of(
                        "connect_status",
                        status(id),
                        "grpc_calls",
                        calls,
                        "external_vectors",
                        stored,
                        "detail",
                        detail));
    }

    private void jmx(String snapshot) throws Exception {
        var result = connect.execInContainer("java", "-cp", "/tmp", JmxProbe.class.getName());
        text(
                "metrics/" + snapshot + "-jmx.txt",
                "java -cp /tmp JmxProbe exit="
                        + result.getExitCode()
                        + "\n"
                        + result.getStdout()
                        + "\n"
                        + result.getStderr());
        assertEquals(0, result.getExitCode(), result::getStderr);
    }

    private JsonNode status(String id) throws Exception {
        return get("/connectors/" + id + "/status");
    }

    private String taskState(String id) throws Exception {
        return status(id).path("tasks").path(0).path("state").asText();
    }

    private JsonNode get(String path) throws Exception {
        return JSON.readTree(request("GET", path, null));
    }

    private void put(String path, Object payload) throws Exception {
        request("PUT", path, payload);
    }

    private void delete(String id) throws Exception {
        request("DELETE", "/connectors/" + id, null);
    }

    private String request(String method, String path, Object payload) throws Exception {
        var exposed =
                DockerClientFactory.instance()
                        .client()
                        .inspectContainerCmd(connect.getContainerId())
                        .exec()
                        .getNetworkSettings()
                        .getPorts()
                        .getBindings();
        var binding = exposed.get(com.github.dockerjava.api.model.ExposedPort.tcp(8083))[0];
        URI uri =
                URI.create("http://" + connect.getHost() + ":" + binding.getHostPortSpec() + path);
        HttpRequest.BodyPublisher body =
                payload == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(payload));
        var response =
                http.send(
                        HttpRequest.newBuilder(uri)
                                .timeout(Duration.ofSeconds(15))
                                .header("Content-Type", "application/json")
                                .method(method, body)
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(
                    method
                            + " "
                            + path
                            + " returned "
                            + response.statusCode()
                            + ": "
                            + redact(response.body()));
        }
        return response.body();
    }

    private static String vector(String id, int value) throws Exception {
        return JSON.writeValueAsString(Map.of("id", id, "values", List.of(value, 0)));
    }

    private static String struct(String id, int version) throws Exception {
        var fields = new ArrayList<Map<String, Object>>();
        fields.add(Map.of("field", "id", "type", "string"));
        fields.add(Map.of("field", "values", "type", "array", "items", Map.of("type", "float")));
        fields.add(
                Map.of(
                        "field",
                        "metadata",
                        "type",
                        "struct",
                        "fields",
                        List.of(Map.of("field", "category", "type", "string"))));
        Map<String, Object> payload =
                new LinkedHashMap<>(
                        Map.of(
                                "id",
                                id,
                                "values",
                                List.of(0.25, -0.5),
                                "metadata",
                                Map.of("category", "schema")));
        if (version == 2) {
            fields.add(Map.of("field", "extra", "type", "string", "optional", true));
            payload.put("extra", "known only to v2");
        }
        return JSON.writeValueAsString(
                Map.of(
                        "schema",
                        Map.of(
                                "name",
                                "fixtures.Vector",
                                "type",
                                "struct",
                                "version",
                                version,
                                "fields",
                                fields),
                        "payload",
                        payload));
    }

    private static void unpack(Path zip, Path directory) throws IOException {
        Files.createDirectories(directory);
        try (InputStream file = Files.newInputStream(zip);
                var stream = new ZipInputStream(file)) {
            for (ZipEntry entry; (entry = stream.getNextEntry()) != null; ) {
                Path path = directory.resolve(entry.getName()).normalize();
                if (!path.startsWith(directory)) {
                    throw new IOException("ZIP entry escapes plugin directory");
                }
                if (entry.isDirectory()) {
                    Files.createDirectories(path);
                } else if (entry.getName().endsWith(".jar")) {
                    Files.createDirectories(path.getParent());
                    Files.copy(stream, path);
                    path.toFile().setReadable(true, false);
                }
            }
        }
        try (var files = Files.walk(directory)) {
            assertTrue(
                    files.anyMatch(path -> path.toString().endsWith(".jar")),
                    "ZIP contains no JARs");
        }
    }

    private static String property(String name) {
        String value = System.getProperty(name);
        assertNotNull(value, "missing system property " + name);
        assertFalse(value.isBlank(), "blank system property " + name);
        return value;
    }

    private void clean(String item, List<Exception> errors, Action action) {
        try {
            action.run();
            cleanup.add(item + " released");
        } catch (Exception e) {
            cleanup.add(item + " failed: " + e);
            errors.add(e);
        }
    }

    private static void await(String description, Condition condition) throws Exception {
        Instant deadline = Instant.now().plus(WAIT);
        Exception lastFailure = null;
        do {
            try {
                if (condition.ready()) {
                    return;
                }
                lastFailure = null;
            } catch (Exception e) {
                lastFailure = e;
            }
            Thread.sleep(200);
        } while (Instant.now().isBefore(deadline));
        throw new AssertionError("Timed out: " + description, lastFailure);
    }

    private void write(String relative, Object value) throws Exception {
        text(relative, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value));
    }

    private void text(String relative, String value) throws IOException {
        Path path = evidence.resolve(relative);
        Files.createDirectories(path.getParent());
        Files.writeString(path, redact(value));
    }

    private static String redact(String value) {
        return value.replace(PineconeFixture.API_KEY, "[redacted]")
                .replace(AzureEmbeddingFixture.API_KEY, "[redacted]");
    }

    @FunctionalInterface
    interface Condition {
        boolean ready() throws Exception;
    }

    @FunctionalInterface
    interface Action {
        void run() throws Exception;
    }
}
