package io.automq.connectorfactory.evaluate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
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

import javax.jms.BytesMessage;
import javax.jms.Connection;
import javax.jms.DeliveryMode;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;

/** Behavior regression tests for the rewritten JMS source connector. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class JmsSourceE2ETest {
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS = "io.automq.connect.jms.JmsSourceConnector";
    private static final String ACTIVEMQ_IMAGE = "apache/activemq-classic:5.18.7";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(100);

    private final List<String> cleanupEvents = new ArrayList<>();
    private HttpClient http = newHttpClient();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> activemq;
    private GenericContainer<?> connect;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String lastRestFailure;

    @BeforeAll
    void startEnvironment() throws Exception {
        String profile = requiredProperty("connector.runtime.profile");
        if (!profile.equals("rewritten")) {
            throw new IllegalArgumentException(
                    "Migrated tests require the rewritten runtime profile");
        }
        Path pluginZip =
                Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(pluginZip), "connector.plugin.zip must be a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("jms-source-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);

        network = Network.newNetwork();
        kafka =
                new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
                        .withNetwork(network)
                        .withNetworkAliases("kafka")
                        .withListener("kafka:19092");
        activemq =
                new GenericContainer<>(DockerImageName.parse(ACTIVEMQ_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("activemq")
                        .withExposedPorts(61616, 8161)
                        .waitingFor(
                                Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));
        kafka.start();
        activemq.start();
        connect = createConnectContainer(pluginRoot);
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);

        String discovery = get("/connector-plugins");
        writeJson(
                evidenceRoot.resolve("environment/plugin-discovery.json"),
                JSON.readTree(redact(discovery)));
        assertTrue(discovery.contains(CONNECTOR_CLASS), "JMS source connector was not discovered");
        writeEnvironmentEvidence(profile, pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        List<Throwable> failures = new ArrayList<>();
        cleanup(
                "connect: stopped and removed",
                () -> {
                    if (connect != null) {
                        Path log = evidenceRoot.resolve("environment/connect-worker.log");
                        if (!Files.exists(log)) writeText(log, redact(connect.getLogs()));
                        connect.stop();
                    }
                },
                failures);
        cleanup(
                "activemq: stopped and removed",
                () -> {
                    if (activemq != null) {
                        writeText(
                                evidenceRoot.resolve("environment/activemq.log"),
                                redact(activemq.getLogs()));
                        activemq.stop();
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
            Exception failure = new Exception("One or more environment cleanup operations failed");
            failures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    @Test
    @Order(1)
    void mapsTextPayloadAndJmsMetadata() throws Exception {
        String id = "jms-source-data-mapping";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    String messageId =
                            publishText(
                                    queue,
                                    "hello-jms",
                                    message -> {
                                        message.setJMSCorrelationID("corr-1");
                                        message.setJMSType("fixture-text");
                                        message.setStringProperty("fixture", "alpha");
                                    });
                    JsonNode status = startConnector(id, baseConfig(id, queue), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 1);
                    JsonNode key = (JsonNode) records.get(0).get("key");
                    JsonNode value = (JsonNode) records.get(0).get("value");
                    JsonNode payload = value.path("payload");
                    assertEquals(messageId, key.path("payload").path("messageID").asText());
                    assertEquals(messageId, payload.path("messageID").asText());
                    assertEquals("hello-jms", payload.path("text").asText());
                    assertEquals("text", payload.path("messageType").asText());
                    assertEquals("corr-1", payload.path("correlationID").asText());
                    assertEquals("fixture-text", payload.path("type").asText());
                    assertEquals(
                            "alpha",
                            payload.path("properties").path("fixture").path("string").asText());
                    writeResult(
                            id,
                            Map.of(
                                    "status",
                                    status,
                                    "sent_message_id",
                                    messageId,
                                    "records",
                                    records));
                });
    }

    @Test
    @Order(2)
    void assignsCompetingConsumersAcrossTasks() throws Exception {
        String id = "jms-source-task-assignment";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishTexts(
                            queue,
                            List.of("task-1", "task-2", "task-3", "task-4", "task-5", "task-6"));
                    Map<String, String> config = baseConfig(id, queue);
                    config.put("tasks.max", "2");
                    JsonNode status = startConnector(id, config, 2);
                    List<Map<String, Object>> records = consumeRecords(id, 6);
                    assertEquals(2, status.path("tasks").size());
                    assertEquals(6, textValues(records).size());
                    writeResult(id, Map.of("status", status, "records", records));
                });
    }

    @Test
    @Order(3)
    void resumesAfterTaskRestartWithoutObservedDuplicate() throws Exception {
        String id = "jms-source-offset-recovery";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishText(queue, "before-restart", message -> {
                    });
                    startConnector(id, baseConfig(id, queue), 1);
                    List<Map<String, Object>> before = consumeRecords(id, 1);
                    post("/connectors/" + id + "/tasks/0/restart", Map.of());
                    awaitRunning(id, 1);
                    publishText(queue, "after-restart", message -> {
                    });
                    List<Map<String, Object>> after = consumeRecords(id, 2);
                    List<String> values = textValues(after);
                    assertTrue(
                            values.contains("after-restart"),
                            "post-restart JMS message was not delivered");
                    long duplicates = values.stream().filter("before-restart"::equals).count() - 1;
                    assertEquals(0, Math.max(0, duplicates));
                    writeResult(
                            id,
                            Map.of(
                                    "before_restart",
                                    before,
                                    "after_restart",
                                    after,
                                    "duplicates_after_restart",
                                    Math.max(0, duplicates)));
                });
    }

    @Test
    @Order(4)
    void preservesQueueDeliveryOrdering() throws Exception {
        String id = "jms-source-delivery-ordering";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishTexts(queue, List.of("first", "second", "third"));
                    startConnector(id, baseConfig(id, queue), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 3);
                    assertEquals(List.of("first", "second", "third"), textValues(records));
                    writeResult(id, Map.of("records", records));
                });
    }

    @Test
    @Order(5)
    void honorsBatchAndPendingLimitsWithoutLoss() throws Exception {
        String id = "jms-source-batching-backpressure";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishTexts(
                            queue, List.of("batch-1", "batch-2", "batch-3", "batch-4", "batch-5"));
                    Map<String, String> config = baseConfig(id, queue);
                    config.put("batch.size", "2");
                    config.put("max.pending.messages", "2");
                    JsonNode status = startConnector(id, config, 1);
                    List<Map<String, Object>> records = consumeRecords(id, 5);
                    assertEquals(5, textValues(records).size());
                    writeResult(
                            id,
                            Map.of(
                                    "status",
                                    status,
                                    "configured_batch_size",
                                    2,
                                    "configured_max_pending",
                                    2,
                                    "records",
                                    records));
                });
    }

    @Test
    @Order(6)
    void usesOneStableSchemaForTextAndBytesMessages() throws Exception {
        String id = "jms-source-schema-evolution";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishText(queue, "schema-text", message -> {
                    });
                    publishBytes(queue, "schema-bytes".getBytes(UTF_8));
                    startConnector(id, baseConfig(id, queue), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    JsonNode first = (JsonNode) records.get(0).get("value");
                    JsonNode second = (JsonNode) records.get(1).get("value");
                    assertEquals(first.path("schema"), second.path("schema"));
                    assertEquals("text", first.path("payload").path("messageType").asText());
                    assertEquals("bytes", second.path("payload").path("messageType").asText());
                    assertEquals(
                            Base64.getEncoder().encodeToString("schema-bytes".getBytes(UTF_8)),
                            second.path("payload").path("bytes").asText());
                    writeResult(
                            id,
                            Map.of(
                                    "records",
                                    records,
                                    "schema_equal",
                                    first.path("schema").equals(second.path("schema"))));
                });
    }

    @Test
    @Order(7)
    void exposesOperationalStatusAndWorkerLogs() throws Exception {
        String id = "jms-source-observability-operations";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishText(queue, "observable", message -> {
                    });
                    JsonNode status = startConnector(id, baseConfig(id, queue), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 1);
                    boolean logContainsConnector = connect.getLogs().contains(id);
                    assertTrue(
                            logContainsConnector,
                            "worker log did not contain connector instance name");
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
    @Order(8)
    void recoversAfterActiveMqPause() throws Exception {
        String id = "jms-source-external-system-recovery";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishText(queue, "before-broker-outage", message -> {
                    });
                    startConnector(id, baseConfig(id, queue), 1);
                    consumeRecords(id, 1);
                    pauseContainer(activemq);
                    try {
                        Thread.sleep(5000);
                    } finally {
                        unpauseContainer(activemq);
                    }
                    publishTextEventually(queue, "after-broker-outage");
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertTrue(
                            textValues(records).contains("after-broker-outage"),
                            "connector did not recover after ActiveMQ resumed");
                    writeResult(id, Map.of("outage_ms", 5000, "records", records));
                });
    }

    @Test
    @Order(9)
    void recoversAfterConnectWorkerRestart() throws Exception {
        String id = "jms-source-connect-worker-recovery";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishText(queue, "before-worker-restart", message -> {
                    });
                    startConnector(id, baseConfig(id, queue), 1);
                    consumeRecords(id, 1);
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
                    publishText(queue, "after-worker-restart", message -> {
                    });
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertTrue(
                            textValues(records).contains("after-worker-restart"),
                            "connector did not resume after worker restart");
                    writeResult(id, Map.of("records", records));
                });
    }

    @Test
    @Order(10)
    void recoversAfterKafkaPause() throws Exception {
        String id = "jms-source-kafka-recovery";
        String queue = queueName(id);
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    publishText(queue, "before-kafka-outage", message -> {
                    });
                    startConnector(id, baseConfig(id, queue), 1);
                    consumeRecords(id, 1);
                    pauseContainer(kafka);
                    try {
                        publishText(queue, "after-kafka-outage", message -> {
                        });
                        Thread.sleep(5000);
                    } finally {
                        unpauseContainer(kafka);
                    }
                    awaitRunning(id, 1);
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertTrue(
                            textValues(records).contains("after-kafka-outage"),
                            "connector did not deliver the pending JMS message after Kafka"
                                    + " resumed");
                    writeResult(id, Map.of("outage_ms", 5000, "records", records));
                });
    }

    private void runScenario(String id, CheckedRunnable body) throws Exception {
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
            writeJson(
                    scenarioPath(id, "timeline.json"),
                    Map.of("started_at", started.toString(), "ended_at", Instant.now().toString()));
        }
        if (scenarioFailure instanceof Exception exception) throw exception;
        if (scenarioFailure instanceof Error error) throw error;
        if (scenarioFailure != null) throw new AssertionError(scenarioFailure);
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
                                    .equals(
                                            value.path("connector")
                                                    .path("state")
                                                    .asText())) {
                                return false;
                            }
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
        config.put(
                "java.naming.factory.initial",
                "org.apache.activemq.jndi.ActiveMQInitialContextFactory");
        config.put(
                "java.naming.provider.url",
                "failover:(tcp://activemq:61616)?initialReconnectDelay=1000"
                        + "&maxReconnectAttempts=-1&useExponentialBackOff=false");
        config.put("connection.factory.name", "ConnectionFactory");
        config.put("jms.destination.name", queue);
        config.put("jms.destination.type", "queue");
        config.put("kafka.topic", topic);
        config.put("batch.size", "100");
        config.put("max.pending.messages", "100");
        config.put("max.poll.duration", "1000");
        config.put("max.retry.time", "30000");
        config.put("jms.receive.block.duration", "100");
        config.put("initial.poll.wait.time.ms", "100");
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

    private String publishText(String queue, String value, TextCustomizer customizer)
            throws Exception {
        try (Connection connection = brokerConnection();
             Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
             MessageProducer producer = session.createProducer(session.createQueue(queue))) {
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            TextMessage message = session.createTextMessage(value);
            customizer.customize(message);
            producer.send(message);
            return message.getJMSMessageID();
        }
    }

    private void publishTexts(String queue, List<String> values) throws Exception {
        try (Connection connection = brokerConnection();
             Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
             MessageProducer producer = session.createProducer(session.createQueue(queue))) {
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            for (String value : values) producer.send(session.createTextMessage(value));
        }
    }

    private void publishBytes(String queue, byte[] value) throws Exception {
        try (Connection connection = brokerConnection();
             Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
             MessageProducer producer = session.createProducer(session.createQueue(queue))) {
            BytesMessage message = session.createBytesMessage();
            message.writeBytes(value);
            producer.send(message);
        }
    }

    private void publishTextEventually(String queue, String value) throws Exception {
        awaitValue(
                "ActiveMQ accepts a post-outage message",
                () -> {
                    try {
                        publishText(queue, value, message -> {
                        });
                        return true;
                    } catch (Exception failure) {
                        return false;
                    }
                },
                Boolean.TRUE::equals);
    }

    private Connection brokerConnection() throws Exception {
        ActiveMQConnectionFactory factory =
                new ActiveMQConnectionFactory(
                        "tcp://" + activemq.getHost() + ":" + activemq.getMappedPort(61616));
        factory.setConnectResponseTimeout(5000);
        factory.setSendTimeout(5000);
        return factory.createConnection();
    }

    private List<Map<String, Object>> consumeRecords(String topic, int minimum) throws Exception {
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
                                    observed.put("key", parseJson(record.key()));
                                    observed.put("value", parseJson(record.value()));
                                    observed.put(
                                            "key_base64",
                                            record.key() == null
                                                    ? null
                                                    : Base64.getEncoder()
                                                    .encodeToString(record.key()));
                                    observed.put(
                                            "value_base64",
                                            record.value() == null
                                                    ? null
                                                    : Base64.getEncoder()
                                                    .encodeToString(record.value()));
                                    records.add(observed);
                                });
                if (records.size() >= minimum && settleDeadline == null) {
                    settleDeadline = Instant.now().plusSeconds(2);
                }
                if (settleDeadline != null && Instant.now().isAfter(settleDeadline)) break;
            }
        }
        if (records.size() < minimum) {
            throw new AssertionError(
                    "expected at least "
                            + minimum
                            + " records from "
                            + topic
                            + " but observed "
                            + records.size()
                            + ": "
                            + records);
        }
        return records;
    }

    private static JsonNode parseJson(byte[] value) {
        if (value == null) return JSON.nullNode();
        try {
            return JSON.readTree(value);
        } catch (IOException failure) {
            throw new IllegalStateException("Kafka record was not valid JSON", failure);
        }
    }

    private static List<String> textValues(List<Map<String, Object>> records) {
        return records.stream()
                .map(record -> (JsonNode) record.get("value"))
                .map(value -> value.path("payload").path("text").asText())
                .toList();
    }

    private GenericContainer<?> createConnectContainer(Path pluginRoot) throws IOException {
        String properties =
                String.join(
                        "\n",
                        "bootstrap.servers=kafka:19092",
                        "group.id=jms-source-evaluate-connect",
                        "key.converter=org.apache.kafka.connect.json.JsonConverter",
                        "key.converter.schemas.enable=true",
                        "value.converter=org.apache.kafka.connect.json.JsonConverter",
                        "value.converter.schemas.enable=true",
                        "config.storage.topic=jms-source-evaluate-configs",
                        "offset.storage.topic=jms-source-evaluate-offsets",
                        "status.storage.topic=jms-source-evaluate-status",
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
                        MountableFile.forHostPath(pluginRoot), "/opt/connectors/jms-source")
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
        if (connectBaseUrl == null) return;
        HttpResponse<String> response =
                http.send(
                        HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + name))
                                .timeout(Duration.ofSeconds(30))
                                .DELETE()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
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

    private void writeEnvironmentEvidence(String profile, Path pluginZip) throws Exception {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("profile", profile);
        runtime.put("package_origin", "automq");
        runtime.put("kafka_image", "apache/kafka:3.9.1");
        runtime.put("connect_image", "apache/kafka:3.9.1");
        runtime.put("activemq_image", ACTIVEMQ_IMAGE);
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("activemq_container_id", activemq.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.yaml"), runtime);
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);
        writeJson(
                evidenceRoot.resolve("environment/connect-version.json"), JSON.readTree(get("/")));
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

    private static String queueName(String id) {
        return "evaluate." + id.replace('-', '.');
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
        if (value == null) return "";
        return value.replace("admin", "[REDACTED_CREDENTIAL]");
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
        while (Instant.now().isBefore(deadline)) {
            last = supplier.get();
            if (predicate.test(last)) return last;
            Thread.sleep(1000);
        }
        throw new AssertionError("Timed out waiting for " + description + "; last value=" + last);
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

    @FunctionalInterface
    private interface TextCustomizer {
        void customize(TextMessage message) throws Exception;
    }
}
