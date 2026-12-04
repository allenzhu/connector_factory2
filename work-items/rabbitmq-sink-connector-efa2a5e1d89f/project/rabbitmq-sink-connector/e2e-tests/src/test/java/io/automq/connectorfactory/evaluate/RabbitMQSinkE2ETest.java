package io.automq.connectorfactory.evaluate;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.LongString;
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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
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
class RabbitMQSinkE2ETest {
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS =
            "io.automq.connect.rabbitmq.sink.RabbitMQSinkConnector";
    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";
    private static final String RABBITMQ_IMAGE = "rabbitmq:3.13.7-management";
    private static final String RABBIT_USER = "evaluate";
    private static final String RABBIT_PASSWORD = "evaluate-fixture-password";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(90);

    private final List<String> cleanupEvents = new ArrayList<>();
    private HttpClient http = newHttpClient();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> rabbitmq;
    private GenericContainer<?> connect;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String lastRestFailure;

    @BeforeAll
    void startEnvironment() throws Exception {
        String profile = requiredProperty("connector.runtime.profile");
        if (!profile.equals("rewritten")) {
            throw new IllegalArgumentException("Unsupported runtime profile: " + profile);
        }
        Path pluginZip = Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(pluginZip), "connector.plugin.zip must identify a readable ZIP");
        evidenceRoot = evidenceRoot();
        Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
        extractionRoot = Files.createTempDirectory("rabbitmq-sink-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);

        network = Network.newNetwork();
        kafka = new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("kafka")
                .withListener("kafka:19092");
        rabbitmq = new GenericContainer<>(DockerImageName.parse(RABBITMQ_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("rabbitmq")
                .withEnv("RABBITMQ_DEFAULT_USER", RABBIT_USER)
                .withEnv("RABBITMQ_DEFAULT_PASS", RABBIT_PASSWORD)
                .withExposedPorts(5672, 15672)
                .waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(4)));

        kafka.start();
        rabbitmq.start();
        connect = createConnectContainer(profile, pluginRoot);
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);

        JsonNode plugins = getJson("/connector-plugins");
        writeJson(evidenceRoot.resolve("environment/plugin-discovery.json"), plugins);
        assertTrue(plugins.toString().contains(CONNECTOR_CLASS),
                "RabbitMQ sink connector was not discovered: " + plugins);
        JsonNode config = getJson("/connector-plugins/" + CONNECTOR_CLASS + "/config");
        writeJson(evidenceRoot.resolve("environment/connector-config-definition.json"), config);
        writeJson(evidenceRoot.resolve("environment/connect-root.json"), getJson("/"));
        writeEnvironmentEvidence(profile, pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        cleanup("connect: stopped and removed", () -> {
            if (connect != null) {
                if (evidenceRoot != null) {
                    writeText(evidenceRoot.resolve("environment/connect-worker-final.log"),
                            redact(connect.getLogs()));
                }
                connect.stop();
            }
        }, failures);
        cleanup("rabbitmq: stopped and removed", () -> {
            if (rabbitmq != null) {
                if (evidenceRoot != null) {
                    writeText(evidenceRoot.resolve("environment/rabbitmq.log"), redact(rabbitmq.getLogs()));
                }
                rabbitmq.stop();
            }
        }, failures);
        cleanup("kafka: stopped and removed", () -> {
            if (kafka != null) {
                if (evidenceRoot != null) {
                    writeText(evidenceRoot.resolve("environment/kafka.log"), redact(kafka.getLogs()));
                }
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
            Map<String, Object> cleanup = new LinkedHashMap<>();
            cleanup.put("completed_at", Instant.now().toString());
            cleanup.put("events", cleanupEvents);
            cleanup.put("failure_count", failures.size());
            writeJson(evidenceRoot.resolve("environment/cleanup.json"), cleanup);
        }
        if (!failures.isEmpty()) {
            Exception cleanupFailure = new Exception("One or more environment cleanup operations failed");
            failures.forEach(cleanupFailure::addSuppressed);
            throw cleanupFailure;
        }
    }

    @Test
    @Order(1)
    void dataMappingPreservesBodyKeyMetadataAndHeaders() throws Exception {
        String id = "rabbitmq-data-mapping";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            Map<String, String> config = connectorConfig(id);
            config.put("rabbitmq.forward.kafka.key", "true");
            config.put("rabbitmq.forward.kafka.metadata", "true");
            config.put("rabbitmq.forward.kafka.headers", "true");
            startConnector(id, config, 1);
            produce(id, 0, "record-key", "payload-one", Map.of("trace-id", "trace-001"));
            List<RabbitMessage> messages = awaitRabbitMessages(id, 1);
            RabbitMessage message = messages.get(0);
            assertEquals("payload-one", message.body());
            assertEquals("record-key", message.correlationId());
            assertEquals(id, message.headers().get("KAFKA_TOPIC"));
            assertEquals("0", String.valueOf(message.headers().get("KAFKA_PARTITION")));
            assertEquals("0", String.valueOf(message.headers().get("KAFKA_OFFSET")));
            assertEquals("trace-001", String.valueOf(message.headers().get("kafka-trace-id")));
            writeResult(id, Map.of("messages", messages));
        });
    }

    @Test
    @Order(2)
    void assignsTwoPartitionsToTwoTasks() throws Exception {
        String id = "rabbitmq-task-assignment";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 2);
            Map<String, String> config = connectorConfig(id);
            config.put("tasks.max", "2");
            config.put("rabbitmq.forward.kafka.metadata", "true");
            JsonNode status = startConnector(id, config, 2);
            produce(id, 0, "p0", "partition-zero", Map.of());
            produce(id, 1, "p1", "partition-one", Map.of());
            List<RabbitMessage> messages = awaitRabbitMessages(id, 2);
            Set<String> partitions = new HashSet<>();
            for (RabbitMessage message : messages) {
                partitions.add(String.valueOf(message.headers().get("KAFKA_PARTITION")));
            }
            assertEquals(Set.of("0", "1"), partitions);
            assertEquals(2, status.path("tasks").size());
            writeResult(id, Map.of("status", status, "messages", messages));
        });
    }

    @Test
    @Order(3)
    void resumesOffsetsAfterTaskRestart() throws Exception {
        String id = "rabbitmq-offset-recovery";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            startConnector(id, connectorConfig(id), 1);
            produce(id, 0, "before", "before-restart", Map.of());
            awaitRabbitQueueDepth(id, 1);
            post("/connectors/" + id + "/tasks/0/restart", Map.of());
            awaitRunning(id, 1);
            produce(id, 0, "after", "after-restart", Map.of());
            List<RabbitMessage> messages = awaitRabbitMessages(id, 2);
            assertEquals(List.of("before-restart", "after-restart"), bodies(messages));
            writeResult(id, Map.of("messages", messages, "final_status", getJson("/connectors/" + id + "/status")));
        });
    }

    @Test
    @Order(4)
    void preservesDeliveryOrderWithinPartition() throws Exception {
        String id = "rabbitmq-delivery-ordering";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            startConnector(id, connectorConfig(id), 1);
            produceMany(id, List.of("first", "second", "third"));
            List<RabbitMessage> messages = awaitRabbitMessages(id, 3);
            assertEquals(List.of("first", "second", "third"), bodies(messages));
            writeResult(id, Map.of("messages", messages));
        });
    }

    @Test
    @Order(5)
    void converterFailureIsRoutedToDlq() throws Exception {
        String id = "rabbitmq-error-retry-dlq";
        String dlq = id + "-dlq";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            createTopic(dlq, 1);
            Map<String, String> config = connectorConfig(id);
            config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
            config.put("value.converter.schemas.enable", "true");
            config.put("errors.tolerance", "all");
            config.put("errors.log.enable", "true");
            config.put("errors.log.include.messages", "false");
            config.put("errors.deadletterqueue.topic.name", dlq);
            config.put("errors.deadletterqueue.topic.replication.factor", "1");
            config.put("errors.deadletterqueue.context.headers.enable", "true");
            startConnector(id, config, 1);
            produce(id, 0, "bad-record", "not-json", Map.of());
            List<String> dlqValues = consumeKafkaValues(dlq, 1);
            assertEquals(List.of("not-json"), dlqValues);
            assertEquals(0L, rabbitQueueDepth(id));
            writeResult(id, Map.of("dlq_values", dlqValues,
                    "connector_status", getJson("/connectors/" + id + "/status")));
        });
    }

    @Test
    @Order(6)
    void publishesAllRecordsWithSmallAcknowledgementBatches() throws Exception {
        String id = "rabbitmq-batching-backpressure";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            Map<String, String> config = connectorConfig(id);
            config.put("rabbitmq.publish.max.batch.size", "2");
            config.put("consumer.override.max.poll.records", "5");
            startConnector(id, config, 1);
            produceMany(id, List.of("one", "two", "three", "four", "five"));
            List<RabbitMessage> messages = awaitRabbitMessages(id, 5);
            assertEquals(List.of("one", "two", "three", "four", "five"), bodies(messages));
            writeResult(id, Map.of("configured_max_batch_size", 2, "messages", messages));
        });
    }

    @Test
    @Order(7)
    void carriesSchemaVersionedPayloadsWithoutMutation() throws Exception {
        String id = "rabbitmq-schema-evolution";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            startConnector(id, connectorConfig(id), 1);
            String v1 = "{\"schemaVersion\":1,\"id\":1}";
            String v2 = "{\"schemaVersion\":2,\"id\":2,\"label\":\"new\"}";
            produceMany(id, List.of(v1, v2));
            List<RabbitMessage> messages = awaitRabbitMessages(id, 2);
            assertEquals(List.of(v1, v2), bodies(messages));
            writeResult(id, Map.of("messages", messages, "interpretation", "opaque byte payloads"));
        });
    }

    @Test
    @Order(8)
    void exposesOperationalStateThroughConnectRestAndLogs() throws Exception {
        String id = "rabbitmq-observability-operations";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            JsonNode status = startConnector(id, connectorConfig(id), 1);
            produce(id, 0, "observable-key", "observable", Map.of());
            List<RabbitMessage> messages = awaitRabbitMessages(id, 1);
            String logs = connect.getLogs();
            assertTrue(logs.contains("RabbitMQSinkTask") || logs.contains(id),
                    "worker logs must identify the connector task or connector name");
            writeResult(id, Map.of("status", status, "messages", messages,
                    "worker_log_identifies_connector", true));
        });
    }

    @Test
    @Order(9)
    void recoversAfterRabbitMqPause() throws Exception {
        String id = "rabbitmq-external-system-recovery";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            Map<String, String> config = connectorConfig(id);
            config.put("rabbitmq.publish.max.retries", "25");
            config.put("rabbitmq.automatic.recovery.enabled", "true");
            config.put("rabbitmq.network.recovery.interval.ms", "1000");
            startConnector(id, config, 1);
            Instant pausedAt = Instant.now();
            pause(rabbitmq);
            try {
                produce(id, 0, "recovery-key", "after-rabbitmq-outage", Map.of());
                Thread.sleep(2500);
            } finally {
                unpause(rabbitmq);
            }
            List<RabbitMessage> messages = awaitRabbitMessages(id, 1);
            JsonNode status = awaitRunning(id, 1);
            writeResult(id, Map.of("paused_at", pausedAt.toString(),
                    "resumed_at", Instant.now().toString(), "messages", messages, "status", status));
        });
    }

    @Test
    @Order(10)
    void resumesAfterConnectWorkerRestart() throws Exception {
        String id = "rabbitmq-connect-worker-recovery";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            startConnector(id, connectorConfig(id), 1);
            produce(id, 0, "before", "before-worker-restart", Map.of());
            awaitRabbitQueueDepth(id, 1);
            DockerClientFactory.instance().client().restartContainerCmd(connect.getContainerId()).exec();
            refreshConnectBaseUrl();
            JsonNode status = awaitRunning(id, 1);
            produce(id, 0, "after", "after-worker-restart", Map.of());
            List<RabbitMessage> messages = awaitRabbitMessages(id, 2);
            assertEquals(List.of("before-worker-restart", "after-worker-restart"), bodies(messages));
            writeResult(id, Map.of("messages", messages, "status_after_restart", status));
        });
    }

    @Test
    @Order(11)
    void resumesAfterKafkaBrokerPause() throws Exception {
        String id = "rabbitmq-kafka-recovery";
        runScenario(id, () -> {
            prepareRabbit(id);
            createTopic(id, 1);
            startConnector(id, connectorConfig(id), 1);
            Instant pausedAt = Instant.now();
            pause(kafka);
            try {
                Thread.sleep(3500);
            } finally {
                unpause(kafka);
            }
            JsonNode status = awaitRunning(id, 1);
            produce(id, 0, "after", "after-kafka-outage", Map.of());
            List<RabbitMessage> messages = awaitRabbitMessages(id, 1);
            writeResult(id, Map.of("paused_at", pausedAt.toString(),
                    "resumed_at", Instant.now().toString(), "messages", messages, "status", status));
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
                writeText(scenarioPath(id, "connector-cleanup-failure.txt"), stack(cleanupFailure));
            }
            try {
                deleteRabbitResources(id);
            } catch (Exception cleanupFailure) {
                writeText(scenarioPath(id, "rabbitmq-cleanup-failure.txt"), stack(cleanupFailure));
            }
            writeJson(scenarioPath(id, "timeline.json"),
                    Map.of("started_at", started.toString(), "ended_at", Instant.now().toString()));
        }
    }

    private Map<String, String> connectorConfig(String id) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
        config.put("topics", id);
        config.put("key.converter", "org.apache.kafka.connect.storage.StringConverter");
        config.put("value.converter", "org.apache.kafka.connect.converters.ByteArrayConverter");
        config.put("rabbitmq.host", "rabbitmq");
        config.put("rabbitmq.port", "5672");
        config.put("rabbitmq.username", RABBIT_USER);
        config.put("rabbitmq.password", RABBIT_PASSWORD);
        config.put("rabbitmq.exchange", exchange(id));
        config.put("rabbitmq.routing.key", routingKey(id));
        config.put("rabbitmq.delivery.mode", "PERSISTENT");
        config.put("rabbitmq.publish.ack.timeout", "30000");
        return config;
    }

    private JsonNode startConnector(String id, Map<String, String> config, int tasks) throws Exception {
        String response = post("/connectors", Map.of("name", id, "config", config));
        writeJson(scenarioPath(id, "connector-create.json"), JSON.readTree(redact(response)));
        return awaitRunning(id, tasks);
    }

    private JsonNode awaitRunning(String id, int expectedTasks) throws Exception {
        JsonNode status = awaitValue(id + " RUNNING with " + expectedTasks + " task(s)",
                () -> getJsonQuietly("/connectors/" + id + "/status"), value -> {
                    if (value == null || !"RUNNING".equals(value.path("connector").path("state").asText())
                            || value.path("tasks").size() != expectedTasks) return false;
                    for (JsonNode task : value.path("tasks")) {
                        if (!"RUNNING".equals(task.path("state").asText())) return false;
                    }
                    return true;
                });
        writeJson(scenarioPath(id, "connect-status.json"), status);
        return status;
    }

    private void createTopic(String topic, int partitions) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
    }

    private void produceMany(String topic, List<String> values) throws Exception {
        Properties properties = producerProperties();
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            for (int i = 0; i < values.size(); i++) {
                producer.send(new ProducerRecord<>(topic, 0, "key-" + i,
                        values.get(i).getBytes(UTF_8))).get(30, TimeUnit.SECONDS);
            }
            producer.flush();
        }
    }

    private void produce(String topic, int partition, String key, String value,
            Map<String, String> headers) throws Exception {
        Properties properties = producerProperties();
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            ProducerRecord<String, byte[]> record =
                    new ProducerRecord<>(topic, partition, key, value.getBytes(UTF_8));
            headers.forEach((name, headerValue) ->
                    record.headers().add(new RecordHeader(name, headerValue.getBytes(UTF_8))));
            producer.send(record).get(30, TimeUnit.SECONDS);
            producer.flush();
        }
    }

    private Properties producerProperties() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", ByteArraySerializer.class.getName());
        properties.put("acks", "all");
        return properties;
    }

    private List<String> consumeKafkaValues(String topic, int expected) throws Exception {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "evaluate-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<String> values = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
            while (values.size() < expected && Instant.now().isBefore(deadline)) {
                consumer.poll(Duration.ofSeconds(1)).forEach(record ->
                        values.add(record.value() == null ? null : new String(record.value(), UTF_8)));
            }
        }
        assertEquals(expected, values.size(), "expected Kafka records on " + topic);
        return values;
    }

    private void prepareRabbit(String id) throws Exception {
        try (Connection connection = newRabbitConnection(); Channel channel = connection.createChannel()) {
            channel.exchangeDeclare(exchange(id), "direct", false, false, null);
            channel.queueDeclare(queue(id), false, false, false, null);
            channel.queueBind(queue(id), exchange(id), routingKey(id));
        }
    }

    private void deleteRabbitResources(String id) throws Exception {
        if (rabbitmq == null || !rabbitmq.isRunning()) return;
        try (Connection connection = newRabbitConnection(); Channel channel = connection.createChannel()) {
            channel.queueDelete(queue(id));
            channel.exchangeDelete(exchange(id));
        }
    }

    private Connection newRabbitConnection() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(rabbitmq.getHost());
        factory.setPort(rabbitmq.getMappedPort(5672));
        factory.setUsername(RABBIT_USER);
        factory.setPassword(RABBIT_PASSWORD);
        factory.setConnectionTimeout(10000);
        return factory.newConnection("evaluate-observer");
    }

    private long rabbitQueueDepth(String id) throws Exception {
        try (Connection connection = newRabbitConnection(); Channel channel = connection.createChannel()) {
            return channel.messageCount(queue(id));
        }
    }

    private void awaitRabbitQueueDepth(String id, int expected) throws Exception {
        long depth = awaitValue("RabbitMQ queue depth " + expected,
                () -> rabbitQueueDepth(id), value -> value >= expected);
        writeJson(scenarioPath(id, "queue-depth.json"), Map.of("message_count", depth));
    }

    private List<RabbitMessage> awaitRabbitMessages(String id, int expected) throws Exception {
        List<RabbitMessage> messages = new ArrayList<>();
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        try (Connection connection = newRabbitConnection(); Channel channel = connection.createChannel()) {
            while (messages.size() < expected && Instant.now().isBefore(deadline)) {
                GetResponse response = channel.basicGet(queue(id), true);
                if (response == null) {
                    Thread.sleep(500);
                    continue;
                }
                messages.add(toMessage(response));
            }
        }
        assertEquals(expected, messages.size(), "expected RabbitMQ messages for " + id);
        return messages;
    }

    private RabbitMessage toMessage(GetResponse response) {
        AMQP.BasicProperties properties = response.getProps();
        Map<String, Object> headers = new LinkedHashMap<>();
        if (properties.getHeaders() != null) {
            properties.getHeaders().forEach((key, value) -> headers.put(key, normalize(value)));
        }
        return new RabbitMessage(new String(response.getBody(), UTF_8),
                properties.getCorrelationId(), properties.getDeliveryMode(), headers);
    }

    private static Object normalize(Object value) {
        if (value instanceof byte[] bytes) return new String(bytes, UTF_8);
        if (value instanceof LongString longString) return longString.toString();
        return value;
    }

    private static List<String> bodies(List<RabbitMessage> messages) {
        return messages.stream().map(RabbitMessage::body).toList();
    }

    private GenericContainer<?> createConnectContainer(String profile, Path pluginRoot)
            throws IOException {
        String properties = String.join("\n",
                "bootstrap.servers=kafka:19092",
                "group.id=rabbitmq-sink-evaluate-connect",
                "key.converter=org.apache.kafka.connect.storage.StringConverter",
                "value.converter=org.apache.kafka.connect.converters.ByteArrayConverter",
                "config.storage.topic=rabbitmq-sink-evaluate-configs",
                "offset.storage.topic=rabbitmq-sink-evaluate-offsets",
                "status.storage.topic=rabbitmq-sink-evaluate-status",
                "config.storage.replication.factor=1",
                "offset.storage.replication.factor=1",
                "status.storage.replication.factor=1",
                "listeners=http://0.0.0.0:8083",
                "rest.advertised.host.name=connect",
                "plugin.path=/opt/connectors",
                "connector.client.config.override.policy=All",
                "offset.flush.interval.ms=1000",
                "");
        return new GenericContainer<>(DockerImageName.parse(KAFKA_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("connect")
                .withExposedPorts(8083)
                .withCopyFileToContainer(MountableFile.forHostPath(pluginRoot), "/opt/connectors/rabbitmq")
                .withCopyToContainer(Transferable.of(properties.getBytes(UTF_8), 0644),
                        "/opt/evaluate/connect-distributed.properties")
                .withCommand("/bin/bash", "-c",
                        "/opt/kafka/bin/connect-distributed.sh /opt/evaluate/connect-distributed.properties")
                .withLogConsumer(this::appendConnectLog)
                .waitingFor(Wait.forHttp("/connector-plugins").forStatusCode(200)
                        .withStartupTimeout(Duration.ofMinutes(8)));
    }

    private String get(String path) throws Exception {
        return send(HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                .timeout(Duration.ofSeconds(30)).GET().build());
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
        return send(HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json)).build());
    }

    private String send(HttpRequest request) throws Exception {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(request.method() + " " + request.uri().getPath()
                    + " returned " + response.statusCode() + ": " + redact(response.body()));
        }
        return response.body();
    }

    private void deleteConnector(String id) throws Exception {
        if (connectBaseUrl == null) return;
        HttpRequest request = HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + id))
                .timeout(Duration.ofSeconds(30)).DELETE().build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 404
                && (response.statusCode() < 200 || response.statusCode() >= 300)) {
            throw new IOException("DELETE connector returned " + response.statusCode()
                    + ": " + redact(response.body()));
        }
    }

    private void refreshConnectBaseUrl() {
        var inspected = DockerClientFactory.instance().client()
                .inspectContainerCmd(connect.getContainerId()).exec();
        var bindings = inspected.getNetworkSettings().getPorts()
                .getBindings().get(ExposedPort.tcp(8083));
        if (bindings == null || bindings.length == 0) {
            throw new IllegalStateException("Connect REST port is not mapped after restart");
        }
        connectBaseUrl = "http://127.0.0.1:" + bindings[0].getHostPortSpec();
        http = newHttpClient();
    }

    private void pause(GenericContainer<?> container) {
        DockerClientFactory.instance().client().pauseContainerCmd(container.getContainerId()).exec();
    }

    private void unpause(GenericContainer<?> container) {
        DockerClientFactory.instance().client().unpauseContainerCmd(container.getContainerId()).exec();
    }

    private void writeEnvironmentEvidence(String profile, Path pluginZip) throws Exception {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("profile", profile);
        runtime.put("package_origin", "automq-rewritten");
        runtime.put("kafka_version", "3.9.1");
        runtime.put("kafka_image", KAFKA_IMAGE);
        runtime.put("connect_distribution", "apache");
        runtime.put("connect_image", KAFKA_IMAGE);
        runtime.put("rabbitmq_image", RABBITMQ_IMAGE);
        runtime.put("plugin_zip", pluginZip.toString());
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("rabbitmq_container_id", rabbitmq.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);
    }

    private synchronized void appendConnectLog(OutputFrame frame) {
        if (evidenceRoot == null || frame == null) return;
        try {
            Files.writeString(evidenceRoot.resolve("environment/connect-worker.log"),
                    redact(frame.getUtf8String()), UTF_8,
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

    private static String exchange(String id) {
        return "evaluate." + id;
    }

    private static String queue(String id) {
        return "evaluate." + id;
    }

    private static String routingKey(String id) {
        return "route." + id;
    }

    private static String requiredProperty(String name) {
        String value = System.getProperty(name, "").trim();
        if (value.isEmpty()) throw new IllegalArgumentException("Missing system property: " + name);
        return value;
    }

    private static HttpClient newHttpClient() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    private static String redact(String value) {
        return value == null ? "" : value.replace(RABBIT_PASSWORD, "[REDACTED_FIXTURE_PASSWORD]");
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
            if (entries.size() == 1 && Files.isDirectory(entries.get(0))) return entries.get(0);
        }
        return destination;
    }

    private static <T> T awaitValue(String description, CheckedSupplier<T> supplier,
            Predicate<T> predicate) throws Exception {
        Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
        T last = null;
        Throwable lastFailure = null;
        while (Instant.now().isBefore(deadline)) {
            try {
                last = supplier.get();
                if (predicate.test(last)) return last;
                lastFailure = null;
            } catch (Throwable failure) {
                lastFailure = failure;
            }
            Thread.sleep(1000);
        }
        AssertionError timeout = new AssertionError(
                "Timed out waiting for " + description + "; last value=" + last);
        if (lastFailure != null) timeout.initCause(lastFailure);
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

    private record RabbitMessage(
    String body, String correlationId, Integer deliveryMode, Map<String, Object> headers) {
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface CheckedSupplier<T> {
        T get() throws Exception;
    }
}
