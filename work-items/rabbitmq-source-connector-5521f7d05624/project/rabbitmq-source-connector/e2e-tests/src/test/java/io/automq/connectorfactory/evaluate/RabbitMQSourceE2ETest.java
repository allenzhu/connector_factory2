package io.automq.connectorfactory.evaluate;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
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
import java.util.Base64;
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

/**
 * Behavior tests for the migrated RabbitMQ source connector.
 *
 * <p>The ZIP is supplied at runtime and is never copied into this source tree. Tests write raw
 * REST, Kafka and worker observations below the configured evidence directory.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RabbitMQSourceE2ETest {
    private static final ObjectMapper JSON =
        new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS =
        "io.automq.connect.rabbitmq.RabbitMQSourceConnector";
    private static final String RABBIT_IMAGE = "rabbitmq:4.1.8-management-alpine";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(75);

    private HttpClient http = newHttpClient();
    private final List<String> cleanupEvents = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> rabbit;
    private GenericContainer<?> connect;
    private Connection rabbitConnection;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String lastRestFailure;

    @BeforeAll
    void startEnvironment() throws Exception {
        String profile = requiredProperty("connector.runtime.profile");
        if (!profile.equals("original") && !profile.equals("rewritten")) {
            throw new IllegalArgumentException("Unsupported runtime profile: " + profile);
        }
        Path pluginZip = Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(pluginZip), "connector.plugin.zip must be a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("rabbitmq-source-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);

        network = Network.newNetwork();
        kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");
        rabbit = new GenericContainer<>(DockerImageName.parse(RABBIT_IMAGE))
            .withNetwork(network)
            .withNetworkAliases("rabbitmq")
            .withExposedPorts(5672, 15672)
            .withEnv("RABBITMQ_DEFAULT_USER", "guest")
            .withEnv("RABBITMQ_DEFAULT_PASS", "guest")
            .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));
        kafka.start();
        rabbit.start();
        rabbitConnection = openRabbitConnection();
        connect = createConnectContainer(pluginRoot);
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);
        String discovery = get("/connector-plugins");
        writeJson(evidenceRoot.resolve("environment/plugin-discovery.json"), JSON.readTree(redact(discovery)));
        assertTrue(discovery.contains(CONNECTOR_CLASS), "RabbitMQ source connector was not discovered");
        writeEnvironmentEvidence(profile, pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        cleanup("connect: stopped and removed", () -> {
            if (connect != null) {
                if (!Files.exists(evidenceRoot.resolve("environment/connect-worker.log"))) {
                    writeText(evidenceRoot.resolve("environment/connect-worker.log"), redact(connect.getLogs()));
                }
                connect.stop();
            }
        }, failures);
        cleanup("rabbitmq client: closed", () -> {
            if (rabbitConnection != null) rabbitConnection.close();
        }, failures);
        cleanup("rabbitmq: stopped and removed", () -> {
            if (rabbit != null) {
                writeText(evidenceRoot.resolve("environment/rabbitmq.log"), redact(rabbit.getLogs()));
                rabbit.stop();
            }
        }, failures);
        cleanup("kafka: stopped and removed", () -> {
            if (kafka != null) {
                writeText(evidenceRoot.resolve("environment/kafka.log"), redact(kafka.getLogs()));
                kafka.stop();
            }
        }, failures);
        cleanup("network: removed", () -> {
            if (network != null) network.close();
        }, failures);
        cleanup("temporary plugin extraction: removed", () -> {
            if (extractionRoot != null) deleteRecursively(extractionRoot);
        }, failures);
        if (evidenceRoot != null) {
            writeJson(evidenceRoot.resolve("environment/cleanup.json"), Map.of(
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
    void mapsPayloadAndRabbitMetadata() throws Exception {
        String id = "rabbitmq-source-data-mapping";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            Map<String, Object> headers = new LinkedHashMap<>();
            headers.put("fixture", "alpha");
            publish(queue, "hello-rabbit", new AMQP.BasicProperties.Builder()
                .contentType("text/plain").messageId("message-1").headers(headers).build());
            JsonNode status = startConnector(id, baseConfig(id, queue), 1);
            List<Map<String, Object>> records = consumeRecords(id, 1);
            assertTrue("message-1".equals(records.get(0).get("key")), "message id should become the source key");
            assertTrue("hello-rabbit".equals(records.get(0).get("value")), "payload was not preserved");
            Map<?, ?> observedHeaders = (Map<?, ?>) records.get(0).get("headers");
            assertTrue(observedHeaders.keySet().stream().anyMatch(k -> k.toString().equals("rabbitmq.message.id")),
                "message id header was not mapped");
            assertTrue(observedHeaders.keySet().stream().anyMatch(k -> k.toString().equals("rabbitmq.headers.fixture")),
                "custom RabbitMQ header was not mapped");
            writeResult(id, Map.of("status", status, "records", records));
        });
    }

    @Test
    @Order(2)
    void assignsQueuesAcrossTasksAndTopics() throws Exception {
        String id = "rabbitmq-source-task-assignment";
        String queueA = queueName(id + "-a");
        String queueB = queueName(id + "-b");
        String topicA = id + "-a";
        String topicB = id + "-b";
        runScenario(id, List.of(queueA, queueB), () -> {
            createTopic(topicA, 1);
            createTopic(topicB, 1);
            declareQueue(queueA);
            declareQueue(queueB);
            publish(queueA, "from-a", null);
            publish(queueB, "from-b", null);
            Map<String, String> config = baseConfig(topicA, queueA + "," + queueB);
            config.put("tasks.max", "2");
            config.put("rabbitmq.max.queue.per.task", "1");
            config.put("rabbitmq.queue.topic.map", "{\"" + queueA + "\":\"" + topicA
                + "\",\"" + queueB + "\":\"" + topicB + "\"}");
            JsonNode status = startConnector(id, config, 2);
            List<Map<String, Object>> recordsA = consumeRecords(topicA, 1);
            List<Map<String, Object>> recordsB = consumeRecords(topicB, 1);
            assertTrue(recordsA.stream().anyMatch(r -> "from-a".equals(r.get("value"))), "queue A was not assigned");
            assertTrue(recordsB.stream().anyMatch(r -> "from-b".equals(r.get("value"))), "queue B was not assigned");
            writeResult(id, Map.of("status", status, "topic_a_records", recordsA, "topic_b_records", recordsB));
        });
    }

    @Test
    @Order(3)
    void observesDeliveryAfterTaskRestart() throws Exception {
        String id = "rabbitmq-source-offset-recovery";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            publish(queue, "before-restart", null);
            startConnector(id, baseConfig(id, queue), 1);
            List<Map<String, Object>> before = consumeRecords(id, 1);
            post("/connectors/" + id + "/tasks/0/restart", Map.of());
            awaitRunning(id, 1);
            publish(queue, "after-restart", null);
            List<Map<String, Object>> after = consumeRecords(id, 2);
            boolean recovered = after.stream().anyMatch(r -> "after-restart".equals(r.get("value")));
            assertTrue(recovered, "message published after task restart was not delivered");
            long duplicateCount = after.stream().filter(r -> "before-restart".equals(r.get("value"))).count();
            writeResult(id, Map.of("before_restart", before, "after_restart", after,
                "duplicates_after_restart", Math.max(0, duplicateCount - 1)));
        });
    }

    @Test
    @Order(4)
    void preservesQueueDeliveryOrdering() throws Exception {
        String id = "rabbitmq-source-delivery-ordering";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            publish(queue, "first", null);
            publish(queue, "second", null);
            publish(queue, "third", null);
            startConnector(id, baseConfig(id, queue), 1);
            List<Map<String, Object>> records = consumeRecords(id, 3);
            List<String> values = records.stream().map(r -> (String) r.get("value")).toList();
            assertTrue(values.equals(List.of("first", "second", "third")), "queue ordering changed: " + values);
            writeResult(id, Map.of("records", records));
        });
    }

    @Test
    @Order(5)
    void honorsBatchSizeWithoutDroppingMessages() throws Exception {
        String id = "rabbitmq-source-batching-backpressure";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            for (int i = 1; i <= 5; i++) publish(queue, "batch-" + i, null);
            Map<String, String> config = baseConfig(id, queue);
            config.put("batch.size", "2");
            config.put("rabbitmq.prefetch.count", "2");
            JsonNode status = startConnector(id, config, 1);
            List<Map<String, Object>> records = consumeRecords(id, 5);
            assertTrue(records.size() == 5, "batching dropped or duplicated records: " + records);
            writeResult(id, Map.of("status", status, "configured_batch_size", 2, "records", records));
        });
    }

    @Test
    @Order(6)
    void exposesOperationalStateAndLogs() throws Exception {
        String id = "rabbitmq-source-observability-operations";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            publish(queue, "observable", null);
            JsonNode status = startConnector(id, baseConfig(id, queue), 1);
            List<Map<String, Object>> records = consumeRecords(id, 1);
            assertTrue(records.size() == 1, "observability scenario did not consume a record");
            boolean logContainsConnector = connect.getLogs().contains(id);
            assertTrue(logContainsConnector, "worker log did not contain connector name");
            writeResult(id, Map.of("status", status, "records", records, "log_contains_connector", true));
        });
    }

    @Test
    @Order(7)
    void recoversAfterRabbitBrokerPause() throws Exception {
        String id = "rabbitmq-source-external-system-recovery";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            publish(queue, "before-rabbit-outage", null);
            Map<String, String> config = baseConfig(id, queue);
            config.put("rabbitmq.requested.heartbeat.seconds", "2");
            config.put("rabbitmq.network.recovery.interval.ms", "1000");
            startConnector(id, config, 1);
            consumeRecords(id, 1);
            pauseContainer(rabbit);
            try {
                Thread.sleep(5000);
            } finally {
                unpauseContainer(rabbit);
            }
            Thread.sleep(3000);
            publish(queue, "after-rabbit-outage", null);
            List<Map<String, Object>> records = consumeRecords(id, 2);
            assertTrue(records.stream().anyMatch(r -> "after-rabbit-outage".equals(r.get("value"))),
                "connector did not recover after RabbitMQ pause");
            writeResult(id, Map.of("outage_ms", 5000, "records", records));
        });
    }

    @Test
    @Order(8)
    void recoversAfterConnectWorkerRestart() throws Exception {
        String id = "rabbitmq-source-connect-worker-recovery";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            publish(queue, "before-worker-restart", null);
            startConnector(id, baseConfig(id, queue), 1);
            consumeRecords(id, 1);
            DockerClientFactory.instance().client().restartContainerCmd(connect.getContainerId()).exec();
            refreshConnectBaseUrl();
            awaitValue("Connect REST after worker restart", () -> getJsonQuietly("/"), value -> value != null);
            awaitRunning(id, 1);
            publish(queue, "after-worker-restart", null);
            List<Map<String, Object>> records = consumeRecords(id, 2);
            assertTrue(records.stream().anyMatch(r -> "after-worker-restart".equals(r.get("value"))),
                "connector did not recover after Connect worker restart");
            writeResult(id, Map.of("records", records));
        });
    }

    @Test
    @Order(9)
    void recoversAfterKafkaPause() throws Exception {
        String id = "rabbitmq-source-kafka-recovery";
        String queue = queueName(id);
        runScenario(id, List.of(queue), () -> {
            createTopic(id, 1);
            declareQueue(queue);
            publish(queue, "before-kafka-outage", null);
            startConnector(id, baseConfig(id, queue), 1);
            consumeRecords(id, 1);
            pauseContainer(kafka);
            try {
                publish(queue, "after-kafka-outage", null);
                Thread.sleep(5000);
            } finally {
                unpauseContainer(kafka);
            }
            awaitRunning(id, 1);
            List<Map<String, Object>> records = consumeRecords(id, 2);
            assertTrue(records.stream().anyMatch(r -> "after-kafka-outage".equals(r.get("value"))),
                "connector did not recover after Kafka pause");
            writeResult(id, Map.of("outage_ms", 5000, "records", records));
        });
    }

    private void runScenario(String id, List<String> queues, CheckedRunnable body) throws Exception {
        Instant started = Instant.now();
        Throwable scenarioFailure = null;
        try {
            body.run();
        } catch (Throwable failure) {
            scenarioFailure = failure;
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("scenario_id", id);
            details.put("failed_at", Instant.now().toString());
            details.put("exception", failure.toString());
            details.put("stack_trace", stack(failure));
            details.put("connect_status", getJsonQuietly("/connectors/" + id + "/status"));
            details.put("last_rest_failure", lastRestFailure);
            writeJson(scenarioPath(id, "failure.json"), details);
        } finally {
            try {
                deleteConnector(id);
            } catch (Exception cleanupFailure) {
                writeText(scenarioPath(id, "cleanup-failure.txt"), stack(cleanupFailure));
            }
            for (String queue : queues) {
                try {
                    deleteQueue(queue);
                } catch (Exception cleanupFailure) {
                    writeText(scenarioPath(id, "queue-cleanup-failure.txt"), stack(cleanupFailure));
                }
            }
            writeJson(scenarioPath(id, "timeline.json"), Map.of(
                "started_at", started.toString(), "ended_at", Instant.now().toString()));
        }
        if (scenarioFailure instanceof Exception exception) throw exception;
        if (scenarioFailure instanceof Error error) throw error;
        if (scenarioFailure != null) throw new AssertionError(scenarioFailure);
    }

    private JsonNode startConnector(String name, Map<String, String> config, int expectedTasks) throws Exception {
        String response = post("/connectors", Map.of("name", name, "config", config));
        writeJson(scenarioPath(name, "connector-create.json"), JSON.readTree(redact(response)));
        return awaitRunning(name, expectedTasks);
    }

    private JsonNode awaitRunning(String name, int expectedTasks) throws Exception {
        JsonNode status = awaitValue(
            name + " RUNNING",
            () -> getJsonQuietly("/connectors/" + name + "/status"),
            value -> {
                if (value == null || !"RUNNING".equals(value.path("connector").path("state").asText())) return false;
                if (value.path("tasks").size() != expectedTasks) return false;
                for (JsonNode task : value.path("tasks")) {
                    if (!"RUNNING".equals(task.path("state").asText())) return false;
                }
                return true;
            });
        writeJson(scenarioPath(name, "connect-status.json"), status);
        return status;
    }

    private Map<String, String> baseConfig(String topic, String queue) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
        config.put("rabbitmq.host", "rabbitmq");
        config.put("rabbitmq.port", "5672");
        config.put("rabbitmq.username", "guest");
        config.put("rabbitmq.password", "guest");
        config.put("rabbitmq.virtual.host", "/");
        config.put("rabbitmq.queue", queue);
        config.put("kafka.topic", topic);
        config.put("batch.size", "100");
        config.put("backoff.time.ms", "100");
        config.put("rabbitmq.prefetch.count", "100");
        config.put("rabbitmq.automatic.recovery.enabled", "true");
        config.put("rabbitmq.topology.recovery.enabled", "true");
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
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all()
                .get(30, TimeUnit.SECONDS);
        }
    }

    private void declareQueue(String queue) throws Exception {
        try (Channel channel = rabbitConnection.createChannel()) {
            // Keep the fixture until the scenario cleanup; auto-delete would remove it
            // as soon as this declaration channel closes, before the Connect task probes it.
            channel.queueDeclare(queue, false, false, false, null);
        }
    }

    private void deleteQueue(String queue) throws Exception {
        if (rabbitConnection == null || !rabbitConnection.isOpen()) return;
        try (Channel channel = rabbitConnection.createChannel()) {
            channel.queueDelete(queue);
        }
    }

    private void publish(String queue, String value, AMQP.BasicProperties properties) throws Exception {
        try (Connection connection = openRabbitConnection(); Channel channel = connection.createChannel()) {
            channel.basicPublish("", queue, properties, value.getBytes(UTF_8));
        }
    }

    private List<Map<String, Object>> consumeRecords(String topic, int minimum) throws Exception {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "evaluate-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<Map<String, Object>> records = new ArrayList<>();
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        Instant settleDeadline = null;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of(topic));
            while (Instant.now().isBefore(deadline)) {
                consumer.poll(Duration.ofSeconds(1)).forEach(record -> {
                    Map<String, Object> observed = new LinkedHashMap<>();
                    observed.put("topic", record.topic());
                    observed.put("partition", record.partition());
                    observed.put("offset", record.offset());
                    observed.put("key", record.key() == null ? null : new String(record.key(), UTF_8));
                    observed.put("value", record.value() == null ? null : new String(record.value(), UTF_8));
                    observed.put("value_base64", record.value() == null
                        ? null
                        : Base64.getEncoder().encodeToString(record.value()));
                    Map<String, Object> headers = new LinkedHashMap<>();
                    for (Header header : record.headers()) {
                        headers.put(header.key(), header.value() == null ? null : new String(header.value(), UTF_8));
                    }
                    observed.put("headers", headers);
                    records.add(observed);
                });
                if (records.size() >= minimum && settleDeadline == null) settleDeadline = Instant.now().plusSeconds(2);
                if (settleDeadline != null && Instant.now().isAfter(settleDeadline)) break;
            }
        }
        if (records.size() < minimum) {
            throw new AssertionError("expected at least " + minimum + " records from " + topic
                + " but observed " + records.size() + ": " + records);
        }
        return records;
    }

    private Connection openRabbitConnection() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(rabbit.getHost());
        factory.setPort(rabbit.getMappedPort(5672));
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setConnectionTimeout(15000);
        return factory.newConnection();
    }

    private GenericContainer<?> createConnectContainer(Path pluginRoot) throws IOException {
        String properties = String.join("\n",
            "bootstrap.servers=kafka:19092",
            "group.id=rabbitmq-source-evaluate-connect",
            "key.converter=org.apache.kafka.connect.storage.StringConverter",
            "value.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
            "config.storage.topic=rabbitmq-source-evaluate-configs",
            "offset.storage.topic=rabbitmq-source-evaluate-offsets",
            "status.storage.topic=rabbitmq-source-evaluate-status",
            "config.storage.replication.factor=1",
            "offset.storage.replication.factor=1",
            "status.storage.replication.factor=1",
            "listeners=http://0.0.0.0:8083",
            "rest.advertised.host.name=connect",
            "plugin.path=/opt/connectors",
            "offset.flush.interval.ms=1000", "");
        return new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.1"))
            .withNetwork(network)
            .withNetworkAliases("connect")
            .withExposedPorts(8083)
            .withCopyFileToContainer(MountableFile.forHostPath(pluginRoot), "/opt/connectors/rabbitmq-source")
            .withCopyToContainer(
                Transferable.of(properties.getBytes(UTF_8), 0644),
                "/opt/evaluate/connect-distributed.properties")
            .withCommand(
                "/bin/bash", "-c", "/opt/kafka/bin/connect-distributed.sh /opt/evaluate/connect-distributed.properties")
            .withLogConsumer(this::appendConnectLog)
            .withStartupAttempts(1)
            .waitingFor(Wait.forHttp("/connector-plugins")
                .forStatusCode(200)
                .withStartupTimeout(Duration.ofMinutes(8)));
    }

    private String get(String path) throws Exception {
        return send(HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
            .timeout(Duration.ofSeconds(30)).GET().build());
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

    private String post(String path, Object body) throws Exception {
        String json = JSON.writeValueAsString(body);
        return send(HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
            .timeout(Duration.ofSeconds(30)).header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(json)).build());
    }

    private String send(HttpRequest request) throws Exception {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(request.method() + " " + request.uri().getPath() + " returned "
                + response.statusCode() + ": " + redact(response.body()));
        }
        return response.body();
    }

    private void deleteConnector(String name) throws Exception {
        if (connectBaseUrl == null) return;
        HttpResponse<String> response = http.send(
            HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + name))
                .timeout(Duration.ofSeconds(30)).DELETE().build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 404 && (response.statusCode() < 200 || response.statusCode() >= 300)) {
            throw new IOException("DELETE returned " + response.statusCode() + ": " + redact(response.body()));
        }
    }

    private void refreshConnectBaseUrl() {
        var inspected = DockerClientFactory.instance().client().inspectContainerCmd(connect.getContainerId()).exec();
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

    private void writeEnvironmentEvidence(String profile, Path pluginZip) throws Exception {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("profile", profile);
        runtime.put("package_origin", "confluent");
        runtime.put("kafka_image", "apache/kafka:3.9.1");
        runtime.put("connect_image", "apache/kafka:3.9.1");
        runtime.put("rabbitmq_image", RABBIT_IMAGE);
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("rabbitmq_container_id", rabbit.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.yaml"), runtime);
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);
        writeJson(evidenceRoot.resolve("environment/connect-version.json"), JSON.readTree(get("/")));
    }

    private synchronized void appendConnectLog(OutputFrame frame) {
        if (evidenceRoot == null || frame == null) return;
        try {
            Files.writeString(
                evidenceRoot.resolve("environment/connect-worker.log"), redact(frame.getUtf8String()), UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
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
            ? Path.of("target", "evaluate-evidence").toAbsolutePath()
            : Path.of(configured).toAbsolutePath().normalize();
        Files.createDirectories(root.resolve("environment"));
        Files.createDirectories(root.resolve("scenarios"));
        return root;
    }

    private static String queueName(String id) {
        return "evaluate." + id.replace('-', '.');
    }

    private static String requiredProperty(String name) {
        String value = System.getProperty(name, "").trim();
        if (value.isEmpty()) throw new IllegalArgumentException("Missing required system property: " + name);
        return value;
    }

    private static HttpClient newHttpClient() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    private static String redact(String value) {
        return value == null ? "" : value.replace("guest", "[REDACTED_CREDENTIAL]");
    }

    private static String stack(Throwable failure) {
        StringWriter writer = new StringWriter();
        failure.printStackTrace(new PrintWriter(writer));
        return writer.toString();
    }

    private static void writeText(Path path, String value) throws IOException {
        Files.createDirectories(path.getParent());
        Files.writeString(path, value == null ? "" : value, UTF_8);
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
                if (!output.startsWith(destination)) {
                    throw new IOException("ZIP entry escapes extraction root: " + entry.getName());
                }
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

    private static <T> T awaitValue(String description, Supplier<T> supplier, Predicate<T> predicate) throws Exception {
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        T last = null;
        while (Instant.now().isBefore(deadline)) {
            last = supplier.get();
            if (predicate.test(last)) return last;
            Thread.sleep(1000);
        }
        throw new AssertionError("Timed out waiting for " + description + "; last value=" + last);
    }

    private static void deleteRecursively(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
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
