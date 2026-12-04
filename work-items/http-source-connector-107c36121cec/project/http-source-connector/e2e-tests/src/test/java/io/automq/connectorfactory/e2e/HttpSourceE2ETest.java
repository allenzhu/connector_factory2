package io.automq.connectorfactory.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
class HttpSourceE2ETest {
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CONNECTOR_CLASS = "io.automq.connect.http.HttpSourceConnector";
    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";
    private static final String FIXTURE_IMAGE = "python:3.13-alpine";
    private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(90);

    private static final String FIXTURE_SCRIPT =
            """
            import json
            import threading
            from datetime import datetime, timezone
            from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
            from urllib.parse import parse_qs, unquote, urlparse

            lock = threading.Lock()
            scenarios = {}

            def now():
                return datetime.now(timezone.utc).isoformat()

            class Handler(BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"

                def log_message(self, fmt, *args):
                    print("%s - %s" % (now(), fmt % args), flush=True)

                def read_json(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    raw = self.rfile.read(length) if length else b"{}"
                    return json.loads(raw.decode("utf-8"))

                def send_json(self, status, payload):
                    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

                def do_GET(self):
                    parsed = urlparse(self.path)
                    if parsed.path == "/health":
                        self.send_json(200, {"status": "ok"})
                        return
                    if parsed.path.startswith("/__admin/stats/"):
                        scenario = unquote(parsed.path.split("/", 4)[-1])
                        with lock:
                            current = scenarios.get(scenario, {})
                            payload = {"scenario": scenario, "requests": list(current.get("requests", []))}
                        self.send_json(200, payload)
                        return
                    self.serve_data(parsed)

                def do_POST(self):
                    parsed = urlparse(self.path)
                    if parsed.path == "/__admin/reset":
                        self.read_json()
                        with lock:
                            scenarios.clear()
                        self.send_json(200, {"status": "reset"})
                        return
                    if parsed.path == "/__admin/configure":
                        payload = self.read_json()
                        scenario = payload["scenario"]
                        with lock:
                            scenarios[scenario] = {
                                "responses": payload["responses"],
                                "counts": {},
                                "requests": []
                            }
                        self.send_json(200, {"status": "configured", "scenario": scenario})
                        return
                    self.serve_data(parsed)

                def serve_data(self, parsed):
                    prefix = "/data/"
                    if not parsed.path.startswith(prefix):
                        self.send_json(404, {"error": "unknown path", "path": parsed.path})
                        return
                    scenario = unquote(parsed.path[len(prefix):])
                    query = parse_qs(parsed.query, keep_blank_values=True)
                    offset = query.get("offset", [""])[0]
                    entity = query.get("entity", [""])[0]
                    key = entity + "|" + offset
                    body = None
                    if self.command == "POST":
                        body = self.read_json()
                    with lock:
                        current = scenarios.get(scenario)
                        if current is None:
                            selected_key = None
                            selected = {"status": 404, "body": {"error": "scenario not configured"}}
                        else:
                            responses = current["responses"]
                            selected_key = (
                                key
                                if key in responses
                                else "*|" + offset if "*|" + offset in responses else "*|*"
                            )
                            sequence = responses.get(
                                selected_key,
                                [{"status": 404, "body": {"error": "response not configured", "key": key}}],
                            )
                            index = current["counts"].get(selected_key, 0)
                            current["counts"][selected_key] = index + 1
                            selected = sequence[min(index, len(sequence) - 1)]
                        request = {
                            "at": now(),
                            "method": self.command,
                            "path": parsed.path,
                            "query": query,
                            "offset": offset,
                            "entity": entity,
                            "selected_key": selected_key,
                            "status": int(selected.get("status", 200)),
                            "body": body,
                            "headers": {k: v for k, v in self.headers.items() if k.lower() != "authorization"}
                        }
                        if current is not None:
                            current["requests"].append(request)
                    self.send_json(int(selected.get("status", 200)), selected.get("body", {}))

            ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
            """;

    private HttpClient http = newHttpClient();
    private HttpClient fixtureHttp = newHttpClient();
    private final List<String> cleanupEvents = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> fixture;
    private GenericContainer<?> connect;
    private Path extractionRoot;
    private Path evidenceRoot;
    private String connectBaseUrl;
    private String fixtureBaseUrl;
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
        extractionRoot = Files.createTempDirectory("http-source-e2e-plugin-");
        Path pluginRoot = extractPlugin(pluginZip, extractionRoot);

        network = Network.newNetwork();
        kafka =
                new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("kafka")
                        .withListener("kafka:19092");
        fixture =
                new GenericContainer<>(DockerImageName.parse(FIXTURE_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("http-fixture")
                        .withExposedPorts(8080)
                        .withCopyToContainer(
                                Transferable.of(FIXTURE_SCRIPT.getBytes(UTF_8), 0755),
                                "/opt/fixture/server.py")
                        .withCommand("python", "/opt/fixture/server.py")
                        .waitingFor(
                                Wait.forHttp("/health")
                                        .forStatusCode(200)
                                        .withStartupTimeout(Duration.ofMinutes(3)));

        kafka.start();
        fixture.start();
        fixtureBaseUrl = "http://" + fixture.getHost() + ":" + fixture.getMappedPort(8080);
        connect = createConnectContainer(pluginRoot);
        Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
        connect.start();
        connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);

        JsonNode discovery = getConnectJson("/connector-plugins");
        writeJson(evidenceRoot.resolve("environment/plugin-discovery.json"), discovery);
        assertTrue(
                discovery.toString().contains(CONNECTOR_CLASS),
                "HTTP source connector was not discovered");
        JsonNode validation =
                putConnectJson(
                        "/connector-plugins/" + CONNECTOR_CLASS + "/config/validate",
                        baseConnectorConfig("config-validation"));
        writeJson(evidenceRoot.resolve("environment/config-validation.json"), validation);
        writeEnvironmentEvidence(profile, pluginZip);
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
                                    connect.getLogs());
                        }
                        connect.stop();
                    }
                },
                failures);
        cleanup(
                "HTTP fixture: stopped and removed",
                () -> {
                    if (fixture != null) {
                        writeText(
                                evidenceRoot.resolve("environment/http-fixture.log"),
                                fixture.getLogs());
                        fixture.stop();
                    }
                },
                failures);
        cleanup(
                "Kafka: stopped and removed",
                () -> {
                    if (kafka != null) {
                        writeText(evidenceRoot.resolve("environment/kafka.log"), kafka.getLogs());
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
    void mapsJsonResponseDataToKafkaRecords() throws Exception {
        String id = "http-data-mapping";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id", 1, "name",
                                                                                    "alpha",
                                                                                    "active",
                                                                                    true))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    JsonNode status = startConnector(id, baseConnectorConfig(id), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 1);
                    JsonNode value = JSON.readTree((String) records.get(0).get("value"));
                    assertEquals(1, value.path("id").asInt());
                    assertEquals("alpha", value.path("name").asText());
                    assertTrue(value.path("active").asBoolean());
                    writeResult(
                            id,
                            Map.of("status", status, "records", records, "mapped_value", value));
                });
    }

    @Test
    @Order(2)
    void assignsEntitiesAcrossTwoTasks() throws Exception {
        String id = "http-task-assignment";
        runScenario(
                id,
                () -> {
                    String alphaTopic = id + "-alpha";
                    String betaTopic = id + "-beta";
                    createTopic(alphaTopic, 1);
                    createTopic(betaTopic, 1);
                    configureFixture(
                            id,
                            plan(
                                    "alpha|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id", 1,
                                                                                    "entity",
                                                                                    "alpha"))))),
                                    "alpha|1", sequence(ok(Map.of("data", List.of()))),
                                    "beta|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id", 1,
                                                                                    "entity",
                                                                                    "beta"))))),
                                    "beta|1", sequence(ok(Map.of("data", List.of())))));
                    Map<String, String> config = baseConnectorConfig(id);
                    config.put("tasks.max", "2");
                    config.put("entity.names", "alpha,beta");
                    config.put("topic.name.pattern", id + "-${entityName}");
                    config.put("url", fixtureUrl(id) + "?offset=${offset}&entity=${entityName}");
                    JsonNode status = startConnector(id, config, 2);
                    List<Map<String, Object>> alpha = consumeRecords(alphaTopic, 1);
                    List<Map<String, Object>> beta = consumeRecords(betaTopic, 1);
                    assertEquals(
                            "alpha",
                            JSON.readTree((String) alpha.get(0).get("value"))
                                    .path("entity")
                                    .asText());
                    assertEquals(
                            "beta",
                            JSON.readTree((String) beta.get(0).get("value"))
                                    .path("entity")
                                    .asText());
                    writeResult(
                            id,
                            Map.of("status", status, "alpha_records", alpha, "beta_records", beta));
                });
    }

    @Test
    @Order(3)
    void resumesFromCommittedChainingOffset() throws Exception {
        String id = "http-offset-recovery";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "value",
                                                                                    "before-restart"))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    Map<String, String> config = chainingConnectorConfig(id);
                    startConnector(id, config, 1);
                    assertJsonIds(consumeRecords(id, 1), List.of(1));
                    Thread.sleep(2500);
                    deleteConnector(id);
                    configureFixture(
                            id,
                            plan(
                                    "|1",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    2,
                                                                                    "value",
                                                                                    "after-restart"))))),
                                    "|2", sequence(ok(Map.of("data", List.of())))));
                    JsonNode status = startConnector(id, config, 1);
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertJsonIds(records, List.of(1, 2));
                    writeResult(
                            id,
                            Map.of(
                                    "status",
                                    status,
                                    "records",
                                    records,
                                    "duplicates",
                                    0,
                                    "resumed_offset",
                                    "1"));
                });
    }

    @Test
    @Order(4)
    void preservesArrayRecordOrdering() throws Exception {
        String id = "http-delivery-ordering";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "sequence",
                                                                                    "first"),
                                                                            Map.of(
                                                                                    "id",
                                                                                    2,
                                                                                    "sequence",
                                                                                    "second"),
                                                                            Map.of(
                                                                                    "id",
                                                                                    3,
                                                                                    "sequence",
                                                                                    "third"))))),
                                    "|3", sequence(ok(Map.of("data", List.of())))));
                    startConnector(id, baseConnectorConfig(id), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 3);
                    assertJsonIds(records, List.of(1, 2, 3));
                    writeResult(id, Map.of("records", records, "observed_order", List.of(1, 2, 3)));
                });
    }

    @Test
    @Order(5)
    void retriesConfiguredHttpFailureThenPublishes() throws Exception {
        String id = "http-error-retry-dlq";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    response(500, Map.of("error", "temporary")),
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "recovered",
                                                                                    true))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    Map<String, String> config = baseConnectorConfig(id);
                    config.put("max.retries", "5");
                    config.put("retry.backoff.ms", "250");
                    config.put("retry.on.status.codes", "500");
                    JsonNode status = startConnector(id, config, 1);
                    List<Map<String, Object>> records = consumeRecords(id, 1);
                    JsonNode requests = fixtureStats(id);
                    long offsetZeroRequests = countOffsetRequests(requests, "0");
                    assertTrue(
                            offsetZeroRequests >= 2,
                            "expected at least one HTTP retry: " + requests);
                    assertTrue(
                            JSON.readTree((String) records.get(0).get("value"))
                                    .path("recovered")
                                    .asBoolean());
                    writeResult(
                            id,
                            Map.of(
                                    "status",
                                    status,
                                    "records",
                                    records,
                                    "offset_zero_request_count",
                                    offsetZeroRequests));
                });
    }

    @Test
    @Order(6)
    void drainsResponseLargerThanPollBatch() throws Exception {
        String id = "http-batching-backpressure";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of("id", 1),
                                                                            Map.of("id", 2),
                                                                            Map.of("id", 3),
                                                                            Map.of("id", 4),
                                                                            Map.of("id", 5))))),
                                    "|5", sequence(ok(Map.of("data", List.of())))));
                    Map<String, String> config = baseConnectorConfig(id);
                    config.put("max.batch.size", "2");
                    startConnector(id, config, 1);
                    List<Map<String, Object>> records = consumeRecords(id, 5);
                    assertJsonIds(records, List.of(1, 2, 3, 4, 5));
                    writeResult(
                            id,
                            Map.of(
                                    "configured_max_batch_size",
                                    2,
                                    "records",
                                    records,
                                    "record_count",
                                    records.size()));
                });
    }

    @Test
    @Order(7)
    void emitsDistinctSchemasAsPayloadEvolves() throws Exception {
        String id = "http-schema-evolution";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0", sequence(ok(Map.of("data", List.of(Map.of("id", 1))))),
                                    "|1",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id", 2,
                                                                                    "label",
                                                                                    "new"))))),
                                    "|2", sequence(ok(Map.of("data", List.of())))));
                    Map<String, String> config = baseConnectorConfig(id);
                    config.put("value.converter.schemas.enable", "true");
                    startConnector(id, config, 1);
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    JsonNode v1 = JSON.readTree((String) records.get(0).get("value"));
                    JsonNode v2 = JSON.readTree((String) records.get(1).get("value"));
                    assertEquals(1, v1.path("payload").path("id").asInt());
                    assertEquals("new", v2.path("payload").path("label").asText());
                    assertTrue(
                            v2.path("schema").path("fields").size()
                                    > v1.path("schema").path("fields").size(),
                            "expected evolved record schema: v1=" + v1 + ", v2=" + v2);
                    writeResult(
                            id,
                            Map.of(
                                    "records",
                                    records,
                                    "schema_v1",
                                    v1.path("schema"),
                                    "schema_v2",
                                    v2.path("schema")));
                });
    }

    @Test
    @Order(8)
    void exposesRunningStateRequestTraceAndWorkerLogs() throws Exception {
        String id = "http-observability-operations";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "observable",
                                                                                    true))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    JsonNode status = startConnector(id, baseConnectorConfig(id), 1);
                    List<Map<String, Object>> records = consumeRecords(id, 1);
                    JsonNode requests = fixtureStats(id);
                    assertEquals("RUNNING", status.path("connector").path("state").asText());
                    assertTrue(
                            status.path("tasks").size() == 1
                                    && "RUNNING"
                                            .equals(
                                                    status.path("tasks")
                                                            .get(0)
                                                            .path("state")
                                                            .asText()));
                    assertTrue(requests.path("requests").size() >= 1);
                    assertTrue(
                            connect.getLogs().contains(id),
                            "worker log does not contain connector name");
                    writeResult(
                            id,
                            Map.of(
                                    "status",
                                    status,
                                    "records",
                                    records,
                                    "request_count",
                                    requests.path("requests").size(),
                                    "log_contains_connector",
                                    true));
                });
    }

    @Test
    @Order(9)
    void recoversAfterHttpEndpointOutage() throws Exception {
        String id = "http-external-system-recovery";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "phase",
                                                                                    "before-outage"))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    Map<String, String> config = baseConnectorConfig(id);
                    config.put("request.interval.ms", "2000");
                    config.put("max.retries", "30");
                    config.put("retry.backoff.ms", "250");
                    startConnector(id, config, 1);
                    assertJsonIds(consumeRecords(id, 1), List.of(1));
                    pauseContainer(fixture);
                    try {
                        Thread.sleep(3500);
                    } finally {
                        unpauseContainer(fixture);
                    }
                    configureFixture(
                            id,
                            plan(
                                    "|1",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    2,
                                                                                    "phase",
                                                                                    "after-outage"))))),
                                    "|2", sequence(ok(Map.of("data", List.of())))));
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertJsonIds(records, List.of(1, 2));
                    writeResult(
                            id, Map.of("outage_ms", 3500, "records", records, "recovered", true));
                });
    }

    @Test
    @Order(10)
    void recoversAfterConnectWorkerRestart() throws Exception {
        String id = "http-connect-worker-recovery";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "phase",
                                                                                    "before-worker-restart"))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    startConnector(id, chainingConnectorConfig(id), 1);
                    assertJsonIds(consumeRecords(id, 1), List.of(1));
                    Thread.sleep(2500);
                    DockerClientFactory.instance()
                            .client()
                            .restartContainerCmd(connect.getContainerId())
                            .exec();
                    refreshConnectBaseUrl();
                    awaitValue(
                            "Connect REST after worker restart",
                            () -> getConnectJsonQuietly("/"),
                            value -> value != null);
                    JsonNode status = awaitRunning(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|1",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    2,
                                                                                    "phase",
                                                                                    "after-worker-restart"))))),
                                    "|2", sequence(ok(Map.of("data", List.of())))));
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertJsonIds(records, List.of(1, 2));
                    writeResult(id, Map.of("status", status, "records", records, "duplicates", 0));
                });
    }

    @Test
    @Order(11)
    void recoversAfterKafkaOutage() throws Exception {
        String id = "http-kafka-recovery";
        runScenario(
                id,
                () -> {
                    createTopic(id, 1);
                    configureFixture(
                            id,
                            plan(
                                    "|0",
                                            sequence(
                                                    ok(
                                                            Map.of(
                                                                    "data",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "id",
                                                                                    1,
                                                                                    "phase",
                                                                                    "before-kafka-outage"))))),
                                    "|1", sequence(ok(Map.of("data", List.of())))));
                    startConnector(id, chainingConnectorConfig(id), 1);
                    assertJsonIds(consumeRecords(id, 1), List.of(1));
                    pauseContainer(kafka);
                    try {
                        configureFixture(
                                id,
                                plan(
                                        "|1",
                                                sequence(
                                                        ok(
                                                                Map.of(
                                                                        "data",
                                                                        List.of(
                                                                                Map.of(
                                                                                        "id",
                                                                                        2,
                                                                                        "phase",
                                                                                        "during-kafka-outage"))))),
                                        "|2", sequence(ok(Map.of("data", List.of())))));
                        Thread.sleep(3500);
                    } finally {
                        unpauseContainer(kafka);
                    }
                    List<Map<String, Object>> records = consumeRecords(id, 2);
                    assertJsonIds(records, List.of(1, 2));
                    writeResult(id, Map.of("outage_ms", 3500, "records", records, "duplicates", 0));
                });
    }

    private void runScenario(String id, CheckedRunnable body) throws Exception {
        Instant started = Instant.now();
        Path scenarioRoot = evidenceRoot.resolve("scenarios").resolve(id);
        if (Files.exists(scenarioRoot)) deleteRecursively(scenarioRoot);
        resetFixture();
        try {
            body.run();
        } catch (Throwable failure) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("scenario_id", id);
            details.put("failed_at", Instant.now().toString());
            details.put("exception", failure.toString());
            details.put("stack_trace", stack(failure));
            details.put("connect_status", getConnectJsonQuietly("/connectors/" + id + "/status"));
            details.put("last_rest_failure", lastRestFailure);
            details.put("fixture_requests", fixtureStatsQuietly(id));
            writeJson(scenarioPath(id, "failure.json"), details);
            if (failure instanceof Exception exception) throw exception;
            if (failure instanceof Error error) throw error;
            throw new RuntimeException(failure);
        } finally {
            JsonNode fixtureRequests = fixtureStatsQuietly(id);
            if (fixtureRequests != null)
                writeJson(scenarioPath(id, "fixture-requests.json"), fixtureRequests);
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
        JsonNode response = postConnectJson("/connectors", Map.of("name", name, "config", config));
        writeJson(scenarioPath(name, "connector-create.json"), response);
        return awaitRunning(name, expectedTasks);
    }

    private JsonNode awaitRunning(String name, int expectedTasks) throws Exception {
        JsonNode status =
                awaitValue(
                        name + " RUNNING",
                        () -> getConnectJsonQuietly("/connectors/" + name + "/status"),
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

    private Map<String, String> baseConnectorConfig(String scenario) {
        Map<String, String> config = new LinkedHashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
        config.put("url", fixtureUrl(scenario) + "?offset=${offset}");
        config.put("topic.name.pattern", scenario);
        config.put("http.request.method", "GET");
        config.put("http.initial.offset", "0");
        config.put("http.offset.mode", "SIMPLE_INCREMENTING");
        config.put("http.response.data.json.pointer", "/data");
        config.put("max.batch.size", "100");
        config.put("max.in.flight.requests", "1");
        config.put("max.poll.interval.ms", "100");
        config.put("request.interval.ms", "500");
        config.put("max.retries", "10");
        config.put("retry.backoff.ms", "500");
        config.put("retry.on.status.codes", "400-");
        config.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        config.put("key.converter.schemas.enable", "false");
        config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        config.put("value.converter.schemas.enable", "false");
        config.put("errors.log.enable", "true");
        config.put("errors.log.include.messages", "false");
        return config;
    }

    private Map<String, String> chainingConnectorConfig(String scenario) {
        Map<String, String> config = baseConnectorConfig(scenario);
        config.put("http.offset.mode", "CHAINING");
        config.put("http.offset.json.pointer", "/id");
        config.put("use.http.offset.json.pointer.as.string", "true");
        return config;
    }

    private String fixtureUrl(String scenario) {
        return "http://http-fixture:8080/data/" + scenario;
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
                    settleDeadline = Instant.now().plusSeconds(2);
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

    private static void assertJsonIds(List<Map<String, Object>> records, List<Integer> expected)
            throws Exception {
        List<Integer> actual = new ArrayList<>();
        for (Map<String, Object> record : records) {
            actual.add(JSON.readTree((String) record.get("value")).path("id").asInt());
        }
        assertEquals(expected, actual);
    }

    private void configureFixture(String scenario, Map<String, Object> responses) throws Exception {
        JsonNode result =
                sendFixtureJson(
                        HttpRequest.newBuilder(URI.create(fixtureBaseUrl + "/__admin/configure"))
                                .timeout(Duration.ofSeconds(30))
                                .header("Content-Type", "application/json")
                                .POST(
                                        HttpRequest.BodyPublishers.ofString(
                                                JSON.writeValueAsString(
                                                        Map.of(
                                                                "scenario", scenario,
                                                                "responses", responses))))
                                .build());
        assertEquals("configured", result.path("status").asText());
    }

    private void resetFixture() throws Exception {
        sendFixtureJson(
                HttpRequest.newBuilder(URI.create(fixtureBaseUrl + "/__admin/reset"))
                        .timeout(Duration.ofSeconds(30))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{}"))
                        .build());
    }

    private JsonNode fixtureStats(String scenario) throws Exception {
        return sendFixtureJson(
                HttpRequest.newBuilder(URI.create(fixtureBaseUrl + "/__admin/stats/" + scenario))
                        .timeout(Duration.ofSeconds(30))
                        .GET()
                        .build());
    }

    private JsonNode fixtureStatsQuietly(String scenario) {
        try {
            return fixtureStats(scenario);
        } catch (Exception ignored) {
            return null;
        }
    }

    private static long countOffsetRequests(JsonNode stats, String offset) {
        long count = 0;
        for (JsonNode request : stats.path("requests")) {
            if (offset.equals(request.path("offset").asText())) count++;
        }
        return count;
    }

    private static Map<String, Object> plan(Object... keysAndSequences) {
        if (keysAndSequences.length % 2 != 0)
            throw new IllegalArgumentException("plan requires key/sequence pairs");
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < keysAndSequences.length; i += 2) {
            result.put((String) keysAndSequences[i], keysAndSequences[i + 1]);
        }
        return result;
    }

    @SafeVarargs
    private static List<Map<String, Object>> sequence(Map<String, Object>... responses) {
        return List.of(responses);
    }

    private static Map<String, Object> ok(Object body) {
        return response(200, body);
    }

    private static Map<String, Object> response(int status, Object body) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", status);
        response.put("body", body);
        return response;
    }

    private GenericContainer<?> createConnectContainer(Path pluginRoot) throws IOException {
        String properties =
                String.join(
                        "\n",
                        "bootstrap.servers=kafka:19092",
                        "group.id=http-source-evaluate-connect",
                        "key.converter=org.apache.kafka.connect.json.JsonConverter",
                        "key.converter.schemas.enable=false",
                        "value.converter=org.apache.kafka.connect.json.JsonConverter",
                        "value.converter.schemas.enable=false",
                        "config.storage.topic=http-source-evaluate-configs",
                        "offset.storage.topic=http-source-evaluate-offsets",
                        "status.storage.topic=http-source-evaluate-status",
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
                .withCopyFileToContainer(
                        MountableFile.forHostPath(pluginRoot), "/opt/connectors/http-source")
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

    private JsonNode getConnectJson(String path) throws Exception {
        return JSON.readTree(
                sendConnect(
                        HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                                .timeout(Duration.ofSeconds(30))
                                .GET()
                                .build()));
    }

    private JsonNode getConnectJsonQuietly(String path) {
        try {
            JsonNode value = getConnectJson(path);
            lastRestFailure = null;
            return value;
        } catch (Exception failure) {
            lastRestFailure = failure.toString();
            return null;
        }
    }

    private JsonNode postConnectJson(String path, Object body) throws Exception {
        return JSON.readTree(
                sendConnect(
                        HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                                .timeout(Duration.ofSeconds(30))
                                .header("Content-Type", "application/json")
                                .POST(
                                        HttpRequest.BodyPublishers.ofString(
                                                JSON.writeValueAsString(body)))
                                .build()));
    }

    private JsonNode putConnectJson(String path, Object body) throws Exception {
        return JSON.readTree(
                sendConnect(
                        HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
                                .timeout(Duration.ofSeconds(30))
                                .header("Content-Type", "application/json")
                                .PUT(
                                        HttpRequest.BodyPublishers.ofString(
                                                JSON.writeValueAsString(body)))
                                .build()));
    }

    private String sendConnect(HttpRequest request) throws Exception {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(
                    request.method()
                            + " "
                            + request.uri().getPath()
                            + " returned "
                            + response.statusCode()
                            + ": "
                            + response.body());
        }
        return response.body();
    }

    private JsonNode sendFixtureJson(HttpRequest request) throws Exception {
        HttpResponse<String> response =
                fixtureHttp.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(
                    request.method()
                            + " "
                            + request.uri().getPath()
                            + " returned "
                            + response.statusCode()
                            + ": "
                            + response.body());
        }
        return JSON.readTree(response.body());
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
                    "DELETE returned " + response.statusCode() + ": " + response.body());
        }
        if (response.statusCode() != 404) {
            awaitValue(
                    name + " deletion",
                    () -> getConnectJsonQuietly("/connectors/" + name),
                    value -> value == null);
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
        runtime.put("kafka_image", KAFKA_IMAGE);
        runtime.put("connect_image", KAFKA_IMAGE);
        runtime.put("http_fixture_image", FIXTURE_IMAGE);
        runtime.put("plugin_zip", pluginZip.toString());
        runtime.put("plugin_zip_sha256", sha256(pluginZip));
        runtime.put("started_at", Instant.now().toString());
        runtime.put("kafka_container_id", kafka.getContainerId());
        runtime.put("connect_container_id", connect.getContainerId());
        runtime.put("http_fixture_container_id", fixture.getContainerId());
        writeJson(evidenceRoot.resolve("environment/runtime.json"), runtime);
        writeJson(evidenceRoot.resolve("environment/connect-version.json"), getConnectJson("/"));
    }

    private synchronized void appendConnectLog(OutputFrame frame) {
        if (evidenceRoot == null || frame == null) return;
        try {
            Files.writeString(
                    evidenceRoot.resolve("environment/connect-worker.log"),
                    frame.getUtf8String(),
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
