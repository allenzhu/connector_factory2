package io.automq.connectorfactory.evaluate;

import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.LogManager;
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
class HttpSinkE2ETest {
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS = "io.automq.connect.http.HttpSinkConnector";
    private static final String HTTP_IMAGE = "python:3.12-alpine";
    private static final String HTTP_SCRIPT =
            """
                    import json, os
                    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
                    STATE='/tmp/http-state.json'
                    REQUESTS='/tmp/http-requests.jsonl'
                    def state():
                        try:
                            with open(STATE) as f: return json.load(f)
                        except Exception: return {'mode':'ok'}
                    class Handler(BaseHTTPRequestHandler):
                        def log_message(self, fmt, *args): pass
                        def do_POST(self): self.handle_request()
                        def do_PUT(self): self.handle_request()
                        def do_PATCH(self): self.handle_request()
                        def handle_request(self):
                            length=int(self.headers.get('Content-Length','0'))
                            body=self.rfile.read(length).decode('utf-8','replace')
                            current=state()
                            try:
                                count=sum(1 for _ in open(REQUESTS))
                            except Exception: count=0
                            status = (
                                500
                                if current.get('mode') == 'always-fail'
                                or (current.get('mode') == 'fail-once' and count == 0)
                                else 200
                            )
                            record = {
                                'method': self.command,
                                'path': self.path,
                                'status': status,
                                'body': body,
                                'headers': {k.lower(): v for k, v in self.headers.items()},
                                'at': __import__('datetime').datetime.utcnow().isoformat() + 'Z',
                            }
                            with open(REQUESTS,'a') as f: f.write(json.dumps(record, sort_keys=True)+'\\n')
                            self.send_response(status)
                            self.send_header('Content-Type','application/json')
                            self.end_headers()
                            self.wfile.write(json.dumps({'accepted':status < 400}).encode())
                    open(STATE,'w').write(json.dumps({'mode':'ok'})); open(REQUESTS,'w').close()
                    ThreadingHTTPServer(('0.0.0.0',18080), Handler).serve_forever()
                    """;
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(55);

    private final HttpClient httpClient =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final List<String> cleanupEvents = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> httpServer;
    private GenericContainer<?> connect;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;

    @BeforeAll
    void startEnvironment() throws Exception {
        String profile = requiredProperty("connector.runtime.profile");
        if (!profile.equals("rewritten"))
            throw new IllegalArgumentException("The migrated E2E suite requires the rewritten runtime");
        Path pluginZip =
                Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(pluginZip), "connector.plugin.zip must be a readable ZIP");
        evidenceRoot = evidenceRoot();
        extractionRoot = Files.createTempDirectory("http-sink-evaluate-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);
        installLoggingRuntime(pluginRoot);
        network = Network.newNetwork();
        kafka =
                new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
                        .withNetwork(network)
                        .withNetworkAliases("kafka")
                        .withListener("kafka:19092");
        httpServer =
                new GenericContainer<>(DockerImageName.parse(HTTP_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("http")
                        .withExposedPorts(18080)
                        .withCopyToContainer(
                                Transferable.of(HTTP_SCRIPT.getBytes(UTF_8), 0644),
                                "/tmp/http-server.py")
                        .withCommand("python3", "-u", "/tmp/http-server.py")
                        .waitingFor(
                                Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));
        kafka.start();
        httpServer.start();
        connect = createConnectContainer(profile, pluginRoot);
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);
        String discovery = get("/connector-plugins");
        writeJson(
                evidenceRoot.resolve("environment/plugin-discovery.json"),
                JSON.readTree(discovery));
        assertTrue(discovery.contains(CONNECTOR_CLASS), "HTTP connector was not discovered");
        writeEnvironmentEvidence(profile, pluginZip);
    }

    @AfterAll
    void stopEnvironment() throws Exception {
        if (connect != null) {
            writeText(
                    evidenceRoot.resolve("environment/connect-worker.log"),
                    redact(connect.getLogs()));
            connect.stop();
            cleanupEvents.add("connect: stopped and removed");
        }
        if (httpServer != null) {
            writeText(
                    evidenceRoot.resolve("environment/http-server.log"),
                    redact(httpServer.getLogs()));
            httpServer.stop();
            cleanupEvents.add("http simulator: stopped and removed");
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
        if (evidenceRoot != null)
            writeJson(
                    evidenceRoot.resolve("environment/cleanup.json"),
                    Map.of("completed_at", Instant.now().toString(), "events", cleanupEvents));
    }

    @Test
    @Order(1)
    void basicDataMapping() throws Exception {
        runScenario(
                "http-basic-mapping",
                () -> {
                    String topic = "http-basic-mapping";
                    createTopic(topic, 1);
                    clearRequests();
                    startConnector(topic, connectorConfig(topic, 2), 1);
                    produce(topic, List.of("alpha", "beta"));
                    List<JsonNode> requests = awaitRequests("basic HTTP requests", 1);
                    assertTrue(
                            requests.get(0).path("body").asText().contains("alpha"),
                            "request body omitted first value");
                    writeResult("http-basic-mapping", Map.of("requests", requests));
                });
    }

    @Test
    @Order(2)
    void taskAssignment() throws Exception {
        runScenario(
                "http-task-assignment",
                () -> {
                    String topic = "http-task-assignment";
                    createTopic(topic, 2);
                    clearRequests();
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("tasks.max", "2");
                    JsonNode status = startConnector(topic, config, 2);
                    produce(topic, 0, List.of("partition-zero"));
                    produce(topic, 1, List.of("partition-one"));
                    List<JsonNode> requests = awaitRequests("two task HTTP requests", 2);
                    assertTrue(
                            status.path("tasks").size() == 2, "connector did not start two tasks");
                    writeResult(
                            "http-task-assignment", Map.of("status", status, "requests", requests));
                });
    }

    @Test
    @Order(3)
    void offsetRecovery() throws Exception {
        runScenario(
                "http-offset-recovery",
                () -> {
                    String topic = "http-offset-recovery";
                    createTopic(topic, 1);
                    clearRequests();
                    startConnector(topic, connectorConfig(topic, 1), 1);
                    produce(topic, List.of("before-restart"));
                    awaitRequests("first request", 1);
                    post("/connectors/" + topic + "/tasks/0/restart", Map.of());
                    awaitRunning(topic, 1);
                    produce(topic, List.of("after-restart"));
                    List<JsonNode> requests = awaitRequests("second request", 2);
                    assertTrue(
                            requests.stream()
                                    .anyMatch(
                                            n -> n.path("body").asText().contains("after-restart")),
                            "post-restart value missing");
                    writeResult("http-offset-recovery", Map.of("requests", requests));
                });
    }

    @Test
    @Order(4)
    void deliveryOrdering() throws Exception {
        runScenario(
                "http-delivery-ordering",
                () -> {
                    String topic = "http-delivery-ordering";
                    createTopic(topic, 1);
                    clearRequests();
                    startConnector(topic, connectorConfig(topic, 3), 1);
                    produce(topic, List.of("first", "second", "third"));
                    List<JsonNode> requests = awaitRequests("ordered HTTP request", 1);
                    String body = requests.get(0).path("body").asText();
                    assertTrue(
                            body.indexOf("first") < body.indexOf("second")
                                    && body.indexOf("second") < body.indexOf("third"),
                            "record order changed");
                    writeResult("http-delivery-ordering", Map.of("requests", requests));
                });
    }

    @Test
    @Order(5)
    void errorRetry() throws Exception {
        runScenario(
                "http-error-retry",
                () -> {
                    String topic = "http-error-retry";
                    createTopic(topic, 1);
                    clearRequests();
                    setHttpMode("fail-once");
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("max.retries", "4");
                    config.put("retry.backoff.ms", "200");
                    config.put("retry.on.status.codes", "500");
                    startConnector(topic, config, 1);
                    produce(topic, List.of("retry-me"));
                    List<JsonNode> requests = awaitRequests("retry success", 2);
                    assertTrue(
                            requests.get(0).path("status").asInt() == 500
                                    && requests.get(requests.size() - 1).path("status").asInt()
                                    == 200,
                            "HTTP retry sequence missing");
                    setHttpMode("ok");
                    writeResult("http-error-retry", Map.of("requests", requests));
                });
    }

    @Test
    @Order(6)
    void batching() throws Exception {
        runScenario(
                "http-batching",
                () -> {
                    String topic = "http-batching";
                    createTopic(topic, 1);
                    clearRequests();
                    Map<String, String> config = connectorConfig(topic, 3);
                    config.put("batch.separator", "|");
                    config.put("batch.prefix", "[");
                    config.put("batch.suffix", "]");
                    startConnector(topic, config, 1);
                    produce(topic, List.of("one", "two", "three"));
                    List<JsonNode> requests = awaitRequests("batched request", 1);
                    String body = requests.get(0).path("body").asText();
                    assertTrue(
                            body.contains("one|two|three"),
                            "batch separator/prefix semantics differ: " + body);
                    writeResult("http-batching", Map.of("requests", requests));
                });
    }

    @Test
    @Order(7)
    void schemaEvolution() throws Exception {
        runScenario(
                "http-schema-evolution",
                () -> {
                    String topic = "http-schema-evolution";
                    createTopic(topic, 1);
                    clearRequests();
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("request.body.format", "json");
                    config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
                    config.put("value.converter.schemas.enable", "true");
                    startConnector(topic, config, 1);
                    produceRaw(
                            topic,
                            List.of(
                                    "{\"schema\":{\"type\":\"struct\",\"fields\":["
                                            + "{\"field\":\"id\",\"type\":\"int32\"}],"
                                            + "\"optional\":false,\"name\":\"Fixture\",\"version\":1},"
                                            + "\"payload\":{\"id\":1}}",
                                    "{\"schema\":{\"type\":\"struct\",\"fields\":["
                                            + "{\"field\":\"id\",\"type\":\"int32\"},"
                                            + "{\"field\":\"label\",\"type\":\"string\","
                                            + "\"optional\":true}],\"optional\":false,"
                                            + "\"name\":\"Fixture\",\"version\":2},"
                                            + "\"payload\":{\"id\":2,\"label\":\"new\"}}"));
                    List<JsonNode> requests = awaitRequests("schema requests", 2);
                    assertTrue(
                            requests.stream()
                                    .anyMatch(n -> n.path("body").asText().contains("label")),
                            "evolved field missing");
                    writeResult("http-schema-evolution", Map.of("requests", requests));
                });
    }

    @Test
    @Order(8)
    void observability() throws Exception {
        runScenario(
                "http-observability",
                () -> {
                    String topic = "http-observability";
                    createTopic(topic, 1);
                    clearRequests();
                    JsonNode status = startConnector(topic, connectorConfig(topic, 1), 1);
                    produce(topic, List.of("observable"));
                    List<JsonNode> requests = awaitRequests("observable request", 1);
                    String logs = connect.getLogs();
                    assertTrue(logs.contains(topic), "worker log omitted connector name");
                    writeResult(
                            "http-observability",
                            Map.of(
                                    "status",
                                    status,
                                    "requests",
                                    requests,
                                    "log_contains_connector",
                                    true));
                });
    }

    @Test
    @Order(9)
    void externalSystemRecovery() throws Exception {
        runScenario(
                "http-external-recovery",
                () -> {
                    String topic = "http-external-recovery";
                    createTopic(topic, 1);
                    clearRequests();
                    setHttpMode("always-fail");
                    Map<String, String> config = connectorConfig(topic, 1);
                    config.put("max.retries", "40");
                    config.put("retry.backoff.ms", "200");
                    config.put("retry.on.status.codes", "500");
                    startConnector(topic, config, 1);
                    produce(topic, List.of("after-http-outage"));
                    Thread.sleep(2500);
                    setHttpMode("ok");
                    List<JsonNode> requests = awaitRequests("request after HTTP recovery", 2);
                    assertTrue(
                            requests.stream().anyMatch(n -> n.path("status").asInt() == 200),
                            "request did not recover");
                    writeResult("http-external-recovery", Map.of("requests", requests));
                });
    }

    @Test
    @Order(10)
    void connectWorkerRecovery() throws Exception {
        runScenario(
                "http-worker-recovery",
                () -> {
                    String topic = "http-worker-recovery";
                    createTopic(topic, 1);
                    clearRequests();
                    startConnector(topic, connectorConfig(topic, 1), 1);
                    produce(topic, List.of("before-worker-restart"));
                    awaitRequests("pre-restart request", 1);
                    DockerClientFactory.instance()
                            .client()
                            .restartContainerCmd(connect.getContainerId())
                            .exec();
                    refreshConnectBaseUrl();
                    awaitConnectRest();
                    awaitRunning(topic, 1);
                    produce(topic, List.of("after-worker-restart"));
                    List<JsonNode> requests = awaitRequests("post-restart request", 2);
                    writeResult("http-worker-recovery", Map.of("requests", requests));
                });
    }

    @Test
    @Order(11)
    void kafkaRecovery() throws Exception {
        runScenario(
                "http-kafka-recovery",
                () -> {
                    String topic = "http-kafka-recovery";
                    createTopic(topic, 1);
                    clearRequests();
                    startConnector(topic, connectorConfig(topic, 1), 1);
                    DockerClientFactory.instance()
                            .client()
                            .pauseContainerCmd(kafka.getContainerId())
                            .exec();
                    try {
                        Thread.sleep(2500);
                    } finally {
                        DockerClientFactory.instance()
                                .client()
                                .unpauseContainerCmd(kafka.getContainerId())
                                .exec();
                    }
                    produce(topic, List.of("after-kafka-restart"));
                    List<JsonNode> requests = awaitRequests("post-Kafka request", 1);
                    writeResult("http-kafka-recovery", Map.of("requests", requests));
                });
    }

    private void runScenario(String id, CheckedRunnable body) throws Exception {
        Instant started = Instant.now();
        try {
            setHttpMode("ok");
            body.run();
        } catch (Throwable failure) {
            writeJson(
                    scenarioPath(id, "failure.json"),
                    Map.of(
                            "scenario_id",
                            id,
                            "failed_at",
                            Instant.now().toString(),
                            "exception",
                            failure.toString(),
                            "stack_trace",
                            stack(failure),
                            "connect_status",
                            getJsonQuietly("/connectors/" + id + "/status")));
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

    private Map<String, String> connectorConfig(String topic, int batchSize) {
        Map<String, String> c = new LinkedHashMap<>();
        c.put("connector.class", CONNECTOR_CLASS);
        c.put("tasks.max", "1");
        c.put("topics", topic);
        c.put("http.api.url", "http://http:18080/record");
        c.put("request.method", "POST");
        c.put("request.body.format", "string");
        c.put("batch.max.size", Integer.toString(batchSize));
        c.put("batch.separator", "\\n");
        c.put("behavior.on.null.values", "ignore");
        c.put("max.retries", "2");
        c.put("retry.backoff.ms", "200");
        c.put("retry.on.status.codes", "500");
        c.put("http.connect.timeout.ms", "3000");
        c.put("http.request.timeout.ms", "10000");
        c.put("auth.type", "none");
        c.put("connection.disallow.local.ips", "false");
        c.put("connection.disallow.private.ips", "false");
        c.put("connection.disallow.class.e.ips", "false");
        c.put("confluent.topic.bootstrap.servers", "kafka:19092");
        c.put("confluent.topic.replication.factor", "1");
        c.put("reporter.bootstrap.servers", "kafka:19092");
        c.put("reporter.error.topic.replication.factor", "1");
        c.put("reporter.result.topic.replication.factor", "1");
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
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("acks", "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < values.size(); i++)
                producer.send(new ProducerRecord<>(topic, partition, "key-" + i, values.get(i)))
                        .get(30, TimeUnit.SECONDS);
            producer.flush();
        }
    }

    private void produceRaw(String topic, List<String> values) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka.getBootstrapServers());
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("acks", "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < values.size(); i++)
                producer.send(new ProducerRecord<>(topic, "key-" + i, values.get(i)))
                        .get(30, TimeUnit.SECONDS);
            producer.flush();
        }
    }

    private List<JsonNode> awaitRequests(String description, int expected) throws Exception {
        return awaitValue(description, this::readRequests, value -> value.size() >= expected);
    }

    private List<JsonNode> readRequests() {
        try {
            GenericContainer.ExecResult r =
                    httpServer.execInContainer(
                            "sh", "-c", "cat /tmp/http-requests.jsonl 2>/dev/null || true");
            List<JsonNode> result = new ArrayList<>();
            for (String line : r.getStdout().split("\\R"))
                if (!line.isBlank()) result.add(JSON.readTree(line));
            return result;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void clearRequests() throws Exception {
        httpServer.execInContainer("sh", "-c", ": > /tmp/http-requests.jsonl");
    }

    private void setHttpMode(String mode) throws Exception {
        httpServer.execInContainer(
                "sh", "-c", "printf '{\"mode\":\"" + mode + "\"}' > /tmp/http-state.json");
    }

    private GenericContainer<?> createConnectContainer(String profile, Path pluginRoot)
            throws IOException {
        String props =
                String.join(
                        "\n",
                        "bootstrap.servers=kafka:19092",
                        "group.id=http-evaluate-connect",
                        "key.converter=org.apache.kafka.connect.storage.StringConverter",
                        "value.converter=org.apache.kafka.connect.storage.StringConverter",
                        "config.storage.topic=http-evaluate-configs",
                        "offset.storage.topic=http-evaluate-offsets",
                        "status.storage.topic=http-evaluate-status",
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
                        MountableFile.forHostPath(pluginRoot), "/opt/connectors/http")
                .withCopyToContainer(
                        Transferable.of(props.getBytes(UTF_8), 0644),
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

    private void installLoggingRuntime(Path pluginRoot) throws IOException {
        Path core = codeSourcePath(org.apache.logging.log4j.core.LoggerContext.class);
        Path api = codeSourcePath(LogManager.class);
        Files.copy(
                core,
                pluginRoot.resolve("lib/log4j-core-2.24.3.jar"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(
                api,
                pluginRoot.resolve("lib/log4j-api-2.24.3.jar"),
                StandardCopyOption.REPLACE_EXISTING);
    }

    private static Path codeSourcePath(Class<?> type) throws IOException {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        } catch (Exception e) {
            throw new IOException("Unable to locate runtime logging dependency", e);
        }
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
            return JSON.readTree(get(path));
        } catch (Exception failure) {
            return JSON.nullNode();
        }
    }

    private String post(String path, Object body) throws Exception {
        return send(
                HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                        .timeout(Duration.ofSeconds(30))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                        .build());
    }

    private String send(HttpRequest request) throws Exception {
        HttpResponse<String> response =
                httpClient.send(request, HttpResponse.BodyHandlers.ofString());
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
        HttpResponse<String> response =
                httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 404
                && (response.statusCode() < 200 || response.statusCode() >= 300))
            throw new IOException(
                    "DELETE returned " + response.statusCode() + ": " + redact(response.body()));
    }

    private void refreshConnectBaseUrl() throws Exception {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
        while (Instant.now().isBefore(deadline)) {
            var inspected =
                    DockerClientFactory.instance()
                            .client()
                            .inspectContainerCmd(connect.getContainerId())
                            .exec();
            var bindings = inspected.getNetworkSettings().getPorts().getBindings();
            var binding =
                    bindings == null
                            ? null
                            : bindings.get(com.github.dockerjava.api.model.ExposedPort.tcp(8083));
            if (binding != null && binding.length > 0 && binding[0] != null) {
                connectBaseUrl = "http://" + connect.getHost() + ":" + binding[0].getHostPortSpec();
                return;
            }
            Thread.sleep(250);
        }
        throw new IllegalStateException(
                "Connect REST port binding was not available after worker restart");
    }

    private void awaitConnectRest() throws Exception {
        awaitValue(
                "Connect REST after worker restart",
                () -> getJsonQuietly("/connector-plugins"),
                value -> value != null && value.isArray());
    }

    private void writeEnvironmentEvidence(String profile, Path pluginZip) throws Exception {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("profile", profile);
        r.put("package_origin", "automq");
        r.put("kafka_image", "apache/kafka:3.9.1");
        r.put("connect_image", "apache/kafka:3.9.1");
        r.put("http_image", HTTP_IMAGE);
        r.put("plugin_zip_sha256", sha256(pluginZip));
        r.put("started_at", Instant.now().toString());
        r.put("kafka_container_id", kafka.getContainerId());
        r.put("connect_container_id", connect.getContainerId());
        r.put("http_container_id", httpServer.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.yaml"), r);
        GenericContainer.ExecResult version =
                connect.execInContainer("bash", "-c", "connect-distributed --version 2>&1 || true");
        writeText(
                evidenceRoot.resolve("environment/connect-version.txt"),
                "exit_code="
                        + version.getExitCode()
                        + "\n"
                        + redact(version.getStdout() + version.getStderr()));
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

    private static String redact(String value) {
        return value == null ? "" : value;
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
        while (Instant.now().isBefore(deadline)) {
            try {
                last = supplier.get();
                if (predicate.test(last)) return last;
            } catch (RuntimeException ignored) {
            }
            Thread.sleep(1000);
        }
        throw new AssertionError("Timed out waiting for " + description + "; last value=" + last);
    }

    private static void deleteRecursively(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList())
                Files.deleteIfExists(path);
        }
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }
}
