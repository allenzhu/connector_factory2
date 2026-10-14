package io.automq.connectorfactory.evaluate;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.zip.ZipInputStream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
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
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Exercises the plugin ZIP in an Apache worker against real TLS gRPC requests. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PineconeSinkE2ETest {
    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private static final String CLASS = "io.automq.connect.pinecone.PineconeSinkConnector";
    private String connectorClass = CLASS;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> fixture, connect;
    private Path temporary, evidence;
    private String connectUrl, fixtureUrl;
    private AdminClient admin;
    private final List<String> cleanup = new ArrayList<>();

    @BeforeAll
    void start() throws Exception {
        String profile = System.getProperty("connector.runtime.profile", "rewritten");
        assertEquals("rewritten", profile);
        Path zip = Path.of(System.getProperty("connector.plugin.zip")).toAbsolutePath();
        assertTrue(Files.isRegularFile(zip), "Plugin ZIP required");
        evidence = Path.of(System.getProperty("connector.evidence.dir", "target/evidence")).toAbsolutePath();
        Files.createDirectories(evidence);
        temporary = Files.createTempDirectory(zip.getParent(), "pinecone-test-");
        Path plugin = temporary.resolve("plugin");
        Files.createDirectories(plugin);
        try (var input = new ZipInputStream(Files.newInputStream(zip))) {
            for (var entry = input.getNextEntry(); entry != null; entry = input.getNextEntry()) {
                Path path = plugin.resolve(entry.getName()).normalize();
                if (!path.startsWith(plugin)) throw new IOException("Unsafe ZIP entry");
                if (entry.isDirectory()) Files.createDirectories(path);
                else {
                    Files.createDirectories(path.getParent());
                    Files.copy(input, path);
                }
            }
        }
        Path cert = temporary.resolve("cert.pem"), key = temporary.resolve("key.pem");
        runLocal("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
        "-subj", "/CN=pinecone", "-addext", "subjectAltName=DNS:pinecone", "-keyout", key.toString(), "-out", cert
            .toString());
        Path trust = temporary.resolve("truststore.jks");
        runLocal("keytool", "-importcert", "-noprompt", "-alias", "fixture", "-file", cert.toString(),
        "-keystore", trust.toString(), "-storepass", "fixture-only");
        network = Network.newNetwork();
        kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
            .withNetwork(network).withNetworkAliases("kafka").withListener("kafka:19092");
        fixture = new GenericContainer<>(DockerImageName.parse("python:3.12-slim"))
            .withNetwork(network).withNetworkAliases("pinecone").withExposedPorts(8080)
            .withCopyFileToContainer(MountableFile.forClasspathResource("pinecone_simulator.py"), "/fixture/server.py")
            .withCopyFileToContainer(MountableFile.forHostPath(cert), "/fixture/cert.pem")
            .withCopyFileToContainer(MountableFile.forHostPath(key), "/fixture/key.pem")
            .withCommand("sh", "-c", "pip install --disable-pip-version-check --no-cache-dir grpcio==1.70.0 && py" +
        "thon -u /fixture/server.py")
            .waitingFor(Wait.forHttp("/").forPort(8080).withStartupTimeout(Duration.ofMinutes(5)));
        kafka.start();
        fixture.start();
        fixtureUrl = "http://" + fixture.getHost() + ":" + fixture.getMappedPort(8080);
        admin = AdminClient.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
        connect = connect(profile, plugin, trust);
        connect.start();
        connectUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);
        JsonNode discovery = rest("GET", "/connector-plugins", null);
        write("environment/plugin-discovery.json", discovery);
        {
            List<String> candidates = new ArrayList<>();
            for (JsonNode pluginInfo : discovery)
                if (pluginInfo.path("class").asText().endsWith(".PineconeSinkConnector")) candidates.add(pluginInfo
                    .path("class").asText());
            assertEquals(1, candidates.size(), "Rewritten runtime must discover exactly one PineconeSinkConnector");
            connectorClass = candidates.get(0);
        }
        write("environment/runtime.yaml", Map.of("profile", profile, "package_origin", "automq",
        "connect_distribution", "apache",
        "image", "apache/kafka:3.9.1",
        "kafka_version", "3.9.1", "external_system", "local-python-grpcio:1.70.0",
        "kafka_container", kafka.getContainerId(), "connect_container", connect.getContainerId(),
        "fixture_container", fixture.getContainerId()));
        write("environment/connect-version.json", rest("GET", "/", null));
        sampleMetrics("startup-idle");
    }

    @AfterAll
    void stop() throws Exception {
        if (evidence == null) return;
        if (admin != null) admin.close(Duration.ofSeconds(5));
        if (connect != null) {
            saveLogs("connect-worker", connect);
            connect.stop();
            cleanup.add("connect removed");
        }
        if (fixture != null) {
            saveLogs("pinecone-simulator", fixture);
            fixture.stop();
            cleanup.add("simulator removed");
        }
        if (kafka != null) {
            saveLogs("kafka", kafka);
            kafka.stop();
            cleanup.add("kafka removed");
        }
        if (network != null) {
            network.close();
            cleanup.add("network removed");
        }
        if (temporary != null) {
            try (var paths = Files.walk(temporary)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
            }
            cleanup.add("temporary extraction, TLS key, certificate and truststore removed");
        }
        write("environment/cleanup.json", Map.of("events", cleanup, "completed_at", Instant.now().toString()));
    }

    @Test @Order(1)
    void schemalessMapping() throws Exception {
        scenario("mapping-map", id -> {
            startConnector(id, 1, 1, Map.of());
            var metadata = Map.of("text", "fixture", "number", 4, "bool", true, "tags", List.of("a", "b"));
            produce(id, 0, "ignored-kafka-key", Map.of("id", "map-1", "values", List.of(0.25, 1.5, -2), "metadata",
                metadata));
            JsonNode vector = awaitVector(id, "map-1");
            assertEquals(JSON.valueToTree(List.of(0.25, 1.5, -2.0)), vector.get("values"));
            assertEquals("fixture", vector.at("/metadata/text").asText());
            assertTrue(vector.at("/metadata/bool").asBoolean());
            assertEquals(4.0, vector.at("/metadata/number").asDouble());
            assertEquals("[a, b]", vector.at("/metadata/tags").asText());
            assertTrue(events(id).get(0).get("api_key_present").asBoolean());
            passed(id, Map.of("vector", vector, "events", events(id), "key_header_mapping", "ignored"));
            sampleMetrics("normal-throughput");
        });
    }

    @Test @Order(2)
    void stringAndGeneratedId() throws Exception {
        scenario("mapping-string-uuid", id -> {
            startConnector(id, 1, 1, Map.of("value.converter", "org.apache.kafka.connect.storage.StringConverter"));
            produceRaw(id, 0, "ignored", "{\"values\":[0.5,1],\"metadata\":{\"text\":\"string-fixture\"}}");
            await(() -> eventsQuiet(id).size() == 1, 75);
            JsonNode vector = events(id).get(0).at("/vectors/0");
            assertDoesNotThrow(() -> UUID.fromString(vector.get("id").asText()));
            assertEquals("string-fixture", vector.at("/metadata/text").asText());
            passed(id, Map.of("events", events(id), "generated_id", vector.get("id")));
        });
    }

    @Test @Order(3)
    void taskAssignment() throws Exception {
        scenario("task-assignment", id -> {
            startConnector(id, 2, 2, Map.of());
            produce(id, 0, "a", record("partition-0", 0.25));
            produce(id, 1, "b", record("partition-1", 0.5));
            awaitVector(id, "partition-0");
            awaitVector(id, "partition-1");
            JsonNode status = rest("GET", "/connectors/" + id + "/status", null);
            assertEquals(2, status.get("tasks").size());
            passed(id, Map.of("status", status, "events", events(id), "offsets", offsets(id)));
        });
    }

    @Test @Order(4)
    void committedOffsetSurvivesConnectorRestart() throws Exception {
        scenario("offset-recovery", id -> {
            startConnector(id, 1, 1, Map.of());
            produce(id, 0, "a", record("before", 0.25));
            awaitVector(id, "before");
            awaitOffset(id, 1);
            rest("POST", "/connectors/" + id + "/restart?includeTasks=true", null);
            awaitRunning(id, 1);
            Thread.sleep(1500);
            produce(id, 0, "b", record("after", 0.5));
            awaitVector(id, "after");
            awaitOffset(id, 2);
            assertEquals(1, countVector(id, "before"));
            passed(id, Map.of("events", events(id), "offsets", offsets(id)));
        });
    }

    @Test @Order(5)
    void duplicateIdAndOrdering() throws Exception {
        scenario("delivery-ordering", id -> {
            startConnector(id, 1, 1, Map.of());
            produce(id, 0, "a", record("same-id", 0.25));
            awaitVector(id, "same-id");
            produce(id, 0, "b", record("same-id", 0.5));
            await(() -> vectorQuiet(id, "same-id").at("/values/0").asDouble() == 0.5, 75);
            assertEquals(2, countVector(id, "same-id"));
            passed(id, Map.of("events", events(id), "final_state", vector(id, "same-id")));
        });
    }

    @Test @Order(6)
    void failPolicyAndTaskRecovery() throws Exception {
        scenario("error-fail", id -> {
            startConnector(id, 1, 1, Map.of("behavior.on.error", "FAIL"));
            control(1, 0);
            produce(id, 0, "a", record("recover", 0.25));
            awaitFailed(id);
            sampleMetrics("failure");
            JsonNode failed = rest("GET", "/connectors/" + id + "/status", null);
            assertFalse(fixtureState().get("vectors").has(id + "/recover"));
            rest("POST", "/connectors/" + id + "/tasks/0/restart", null);
            awaitRunning(id, 1);
            awaitVector(id, "recover");
            awaitOffset(id, 1);
            sampleMetrics("retry-after-restart");
            passed(id, Map.of("failed_status", failed, "events", events(id), "offsets", offsets(id)));
        });
    }

    @Test @Order(7)
    void ignorePolicyCommitsLostRecord() throws Exception {
        scenario("error-ignore", id -> {
            startConnector(id, 1, 1, Map.of("behavior.on.error", "IGNORE"));
            control(1, 0);
            produce(id, 0, "a", record("discarded", 0.25));
            await(() -> eventsQuiet(id).size() >= 1, 75);
            awaitOffset(id, 1);
            assertFalse(fixtureState().get("vectors").has(id + "/discarded"));
            awaitRunning(id, 1);
            passed(id, Map.of("events", events(id), "offsets", offsets(id), "record_discarded", true));
        });
    }

    @Test @Order(8)
    void delayAndBackpressure() throws Exception {
        scenario("batching-backpressure", id -> {
            startConnector(id, 1, 1, Map.of("consumer.override.max.poll.records", "3"));
            control(0, 1200);
            for (int i = 0; i < 9; i++) produce(id, 0, "k" + i, record("slow-" + i, 0.25));
            sampleMetrics("delay-backlog");
            for (int i = 0; i < 9; i++) awaitVector(id, "slow-" + i);
            awaitOffset(id, 9);
            sampleMetrics("delay-drained");
            for (JsonNode event : events(id)) {
                assertTrue(event.get("vectors").size() <= 3);
                assertTrue(event.get("completed_at").asDouble() - event.get("started_at").asDouble() >= 1.1);
            }
            passed(id, Map.of("events", events(id), "offsets", offsets(id), "max_poll_records", 3));
        });
    }

    @Test @Order(9)
    void schemaEvolution() throws Exception {
        scenario("schema-evolution", id -> {
            startConnector(id, 1, 1, Map.of("value.converter.schemas.enable", "true"));
            for (int version = 1; version <= 2; version++) {
                List<Map<String, Object>> fields = new ArrayList<>();
                fields.add(Map.of("field", "id", "type", "string", "optional", false));
                fields.add(Map.of("field", "values", "type", "array", "items", Map.of("type", "float"), "optional",
                    false));
                if (version == 2) fields.add(Map.of("field", "new_field", "type", "string", "optional", true));
                Map<String, Object> payload = new LinkedHashMap<>(record("schema-" + version, 0.25));
                if (version == 2) payload.put("new_field", "ignored-extra");
                produce(id, 0, "key", Map.of("schema", Map.of("type", "struct", "name", "fixture.Vector", "version",
                    version, "optional", false, "fields", fields), "payload", payload));
                awaitVector(id, "schema-" + version);
            }
            passed(id, Map.of("events", events(id), "extra_field", "ignored"));
        });
    }

    @Test @Order(10)
    void operationsAndMetricsExposure() throws Exception {
        scenario("observability-operations", id -> {
            startConnector(id, 1, 1, Map.of());
            Map<String, Object> validation = new LinkedHashMap<>(config(id, 1, Map.of()));
            write("static/configdef-dynamic-valid.json", rest("PUT", "/connector-plugins/" + connectorClass
                + "/config/validate", validation));
            validation.put("pinecone.endpoint", "http://pinecone:443");
            JsonNode invalid = rest("PUT", "/connector-plugins/" + connectorClass + "/config/validate", validation);
            boolean endpointRejected = false;
            for (JsonNode item : invalid.get("configs"))
                if (item.at("/definition/name").asText().equals("pinecone.endpoint")) endpointRejected = item
                    .at("/value/errors").size() > 0;
            assertTrue(endpointRejected, "HTTP endpoint must be rejected by HTTPS-only validator");
            write("static/configdef-dynamic.json", invalid);
            sampleMetrics("connector-active-idle");
            Map<String, Object> probes = new LinkedHashMap<>();
            for (String path : List.of("/metrics", "/prometheus", "/actuator/prometheus")) {
                var response = request(connectUrl + path, "GET", null);
                probes.put(path, Map.of("status_code", response.statusCode(), "body", response.body()));
            }
            write("metrics/http-probes.json", probes);
            passed(id, Map.of("status", rest("GET", "/connectors/" + id + "/status", null), "validation",
                invalid, "metrics_probes", probes));
        });
    }

    @Test @Order(11)
    void externalSystemRecovery() throws Exception {
        scenario("external-system-recovery", id -> {
            startConnector(id, 1, 1, Map.of());
            DockerClientFactory.instance().client().pauseContainerCmd(fixture.getContainerId()).exec();
            produce(id, 0, "k", record("external-recover", 0.25));
            Thread.sleep(1200);
            DockerClientFactory.instance().client().unpauseContainerCmd(fixture.getContainerId()).exec();
            awaitVector(id, "external-recover");
            awaitOffset(id, 1);
            passed(id, Map.of("events", events(id), "offsets", offsets(id), "fault"
                , "simulator paused for 1200ms and resumed"));
        });
    }

    @Test @Order(12)
    void workerRecovery() throws Exception {
        scenario("connect-worker-recovery", id -> {
            startConnector(id, 1, 1, Map.of());
            produce(id, 0, "a", record("worker-before", 0.25));
            awaitVector(id, "worker-before");
            awaitOffset(id, 1);
            DockerClientFactory.instance().client().restartContainerCmd(connect.getContainerId()).withTimeout(10)
                .exec();
            refreshConnectUrl();
            awaitRunning(id, 1);
            produce(id, 0, "b", record("worker-after", 0.5));
            awaitVector(id, "worker-after");
            awaitOffset(id, 2);
            assertEquals(1, countVector(id, "worker-before"));
            passed(id, Map.of("events", events(id), "offsets", offsets(id), "status", rest("GET", "/connectors/" + id
                + "/status", null)));
        });
    }

    @Test @Order(13)
    void kafkaRecovery() throws Exception {
        scenario("kafka-recovery", id -> {
            startConnector(id, 1, 1, Map.of());
            produce(id, 0, "a", record("kafka-before", 0.25));
            awaitVector(id, "kafka-before");
            awaitOffset(id, 1);
            DockerClientFactory.instance().client().pauseContainerCmd(kafka.getContainerId()).exec();
            Thread.sleep(2000);
            DockerClientFactory.instance().client().unpauseContainerCmd(kafka.getContainerId()).exec();
            awaitRunning(id, 1);
            produce(id, 0, "b", record("kafka-after", 0.5));
            awaitVector(id, "kafka-after");
            awaitOffset(id, 2);
            assertEquals(1, countVector(id, "kafka-before"));
            passed(id, Map.of("events", events(id), "offsets", offsets(id)));
        });
    }

    @Test @Order(14)
    void azureOpenAiEmbeddings() throws Exception {
        scenario("mapping-azure-embeddings", id -> {
            startConnector(id, 1, 1, Map.of("pinecone.azure.openai", "true", "pinecone.openai.endpoint"
                , "https://pinecone:8443",
            "pinecone.openai.api.key", "fixture-only-azure", "pinecone.openai.deployment", "fixture"));
            produce(id, 0, "k", Map.of("id", "embed-1", "text", "hello-fixture"));
            JsonNode vector = awaitVector(id, "embed-1");
            assertEquals(JSON.valueToTree(List.of(0.25, 0.5, 0.75)), vector.get("values"));
            assertEquals("hello-fixture", vector.at("/metadata/text").asText());
            passed(id, Map.of("events", events(id), "embedding_events", fixtureState().get("embedding_events")));
        });
    }

    private GenericContainer<?> connect(String profile, Path plugin, Path trust) throws Exception {
        String opts = "--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang" +
        "=ALL-UNNAMED "
        + "-Djavax.net.ssl.trustStore=/fixture/truststore.jks -Djavax.net.ssl.trustSto" +
        "rePassword=fixture-only "
        + "-Dio.netty.handler.ssl.noOpenSsl=true -Dcom.sun.management.jmxremote "
        + "-Dcom.sun.management.jmxremote.port=9999 -Dcom.sun.management.jmxremote.rmi" +
        ".port=9999 "
        + "-Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxr" +
        "emote.ssl=false "
        + "-Djava.rmi.server.hostname=localhost";
        GenericContainer<?> worker = new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.1"))
            .withNetwork(network).withNetworkAliases("connect").withExposedPorts(8083, 9999)
            .withCopyFileToContainer(MountableFile.forHostPath(plugin), "/opt/connectors/pinecone")
            .withCopyFileToContainer(MountableFile.forHostPath(trust), "/fixture/truststore.jks")
            .withEnv("KAFKA_OPTS", opts).waitingFor(Wait.forHttp("/connector-plugins").forPort(8083)
            .withStartupTimeout(Duration.ofMinutes(5)));
        String props = String.join("\n", "bootstrap.servers=kafka:19092", "group.id=pinecone-evaluate",
        "key.converter=org.apache.kafka.connect.storage.Str" +
            "ingConverter", "value.converter=org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable=false", "config.storage.topic=pinecone-configs"
            , "offset.storage.topic=pinecone-offsets",
        "status.storage.topic=pinecone-status", "config.storage.replication.factor=1"
            , "offset.storage.replication.factor=1",
        "status.storage.replication.factor=1", "listeners=http://0.0.0.0:8083", "rest.advertised.host.name=connect",
        "plugin.path=/opt/connectors", "offset.flush.interval.ms=500", "connector.client.config.override.policy=All", ""
            );
        worker.withCopyToContainer(Transferable.of(props.getBytes(UTF_8), 0644), "/fixture/worker.properties")
            .withCommand("/bin/bash", "-c", "/opt/kafka/bin/connect-distributed.sh /fixture/worker.properties");
        return worker;
    }

    private Map<String, String> config(String id, int tasks, Map<String, String> extra) {
        Map<String, String> config = new LinkedHashMap<>(Map.of("connector.class", connectorClass, "tasks.max", String
            .valueOf(tasks), "topics", id,
        "pinecone.endpoint", "https://pinecone:443", "pinecone.api.key", "fixture-only-pinecone", "pinecone.namespace",
            id,
        "value.converter", "org.apache.kafka.connect.json.JsonConverter", "value.converter.schemas.enable", "false"));
        config.put("name", id);
        config.putAll(extra);
        return config;
    }

    private void startConnector(String id, int partitions, int tasks, Map<String, String> extra) throws Exception {
        admin.createTopics(List.of(new NewTopic(id, partitions, (short)1))).all().get(30, TimeUnit.SECONDS);
        Map<String, String> config = config(id, tasks, extra);
        write("scenarios/" + id + "/configuration.json", config);
        rest("POST", "/connectors", Map.of("name", id, "config", config));
        awaitRunning(id, tasks);
        write("scenarios/" + id + "/startup-status.json", rest("GET", "/connectors/" + id + "/status", null));
    }

    private void produce(String topic, int partition, String key, Object value) throws Exception {
        produceRaw(topic, partition, key, JSON.writeValueAsString(value));
    }

    private void produceRaw(String topic, int partition, String key, String value) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", kafka.getBootstrapServers(),
            "key.serializer", StringSerializer.class.getName(), "value.serializer", StringSerializer.class
                .getName(), "delivery.timeout.ms", 30000))) {
            var record = new ProducerRecord<>(topic, partition, key, value);
            record.headers().add("fixture-ignored-header", "fixture".getBytes(UTF_8));
            var metadata = producer.send(record).get(35, TimeUnit.SECONDS);
            Path path = evidence.resolve("scenarios/" + topic + "/inputs.jsonl");
            Files.createDirectories(path.getParent());
            Files.writeString(path, JSON.writeValueAsString(Map.of("topic", topic, "partition", partition, "offset",
                metadata.offset(),
            "key", key, "value", value, "headers", Map.of("fixture-ignored-header", "fixture"))) + "\n", UTF_8,
            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }

    private Map<String, Object> record(String id, double value) {
        return Map.of("id", id, "values", List.of(value));
    }

    private JsonNode fixtureState() throws Exception {
        return JSON.readTree(request(fixtureUrl + "/", "GET", null).body());
    }

    private JsonNode events(String id) throws Exception {
        var result = JSON.createArrayNode();
        for (JsonNode event : fixtureState().get("events"))
            if (id.equals(event.get("namespace").asText())) result.add(event);
        return result;
    }

    private JsonNode eventsQuiet(String id) {
        try {
            return events(id);
        } catch (Exception e) {
            return JSON.createArrayNode();
        }
    }

    private JsonNode vector(String id, String vector) throws Exception {
        return fixtureState().get("vectors").path(id + "/" + vector);
    }

    private JsonNode vectorQuiet(String id, String vector) {
        try {
            return vector(id, vector);
        } catch (Exception e) {
            return JSON.createObjectNode();
        }
    }

    private JsonNode awaitVector(String id, String vector) throws Exception {
        await(() -> vectorQuiet(id, vector).has("id"), 75);
        return vector(id, vector);
    }

    private int countVector(String id, String vector) throws Exception {
        int count = 0;
        for (JsonNode event : events(id)) for (JsonNode item : event.get("vectors"))
            if (item.get("id").asText().equals(vector) && event.get("outcome").asText().equals("OK")) count++;
        return count;
    }

    private void control(int failures, int delay) throws Exception {
        request(fixtureUrl + "/control", "POST", Map.of("failures", failures, "delay_ms", delay));
    }

    private JsonNode rest(String method, String path, Object body) throws Exception {
        var response = request(connectUrl + path, method, body);
        if (response.statusCode() < 200 || response.statusCode() >= 300) throw new IOException(method + " " + path
            + " " + response.statusCode() + " " + redact(response.body()));
        return response.body().isBlank() ? JSON.createObjectNode() : JSON.readTree(response.body());
    }

    private HttpResponse<String> request(String url, String method, Object body) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15));
        builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers
            .ofString(JSON.writeValueAsString(body)));
        if (body != null) builder.header("Content-Type", "application/json");
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private void refreshConnectUrl() {
        var inspected = DockerClientFactory.instance().client().inspectContainerCmd(connect.getContainerId()).exec();
        var bindings = inspected.getNetworkSettings().getPorts().getBindings().get(ExposedPort.tcp(8083));
        connectUrl = "http://" + connect.getHost() + ":" + bindings[0].getHostPortSpec();
    }

    private void awaitRunning(String id, int tasks) throws Exception {
        await(() -> {
            try {
                JsonNode status = rest("GET", "/connectors/" + id + "/status", null);
                if (!status.at("/connector/state").asText().equals("RUNNING") || status.get("tasks").size() !=
                    tasks) return false;
                for (JsonNode task : status.get("tasks")) if (!task.get("state").asText()
                    .equals("RUNNING")) return false;
                return true;
            } catch (Exception e) {
                return false;
            }
        }, 120);
    }

    private void awaitFailed(String id) throws Exception {
        await(() -> {
            try {
                return rest("GET", "/connectors/" + id + "/status", null).at("/tasks/0/state").asText()
                    .equals("FAILED");
            } catch (Exception e) {
                return false;
            }
        }, 75);
    }

    private Map<String, Long> offsets(String id) throws Exception {
        Map<String, Long> result = new TreeMap<>();
        for (var entry : admin.listConsumerGroupOffsets("connect-" + id).partitionsToOffsetAndMetadata().get(20,
            TimeUnit.SECONDS).entrySet())
            result.put(entry.getKey().toString(), entry.getValue().offset());
        return result;
    }

    private void awaitOffset(String id, long expected) throws Exception {
        await(() -> {
            try {
                return offsets(id).getOrDefault(id + "-0", -1L) >= expected;
            } catch (Exception e) {
                return false;
            }
        }, 75);
    }

    private void await(BooleanSupplier check, int seconds) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        while (System.nanoTime() < deadline) {
            if (check.getAsBoolean()) return;
            Thread.sleep(250);
        }
        throw new AssertionError("Condition did not become true within " + seconds + "s");
    }

    private void passed(String id, Map<String, ?> result) throws Exception {
        Map<String, Object> observation = new LinkedHashMap<>(result);
        observation.put("scenario_id", id);
        observation.put("status", "BASELINE_PASSED");
        observation.put("observed_at", Instant.now().toString());
        write("scenarios/" + id + "/result.json", observation);
    }

    private void scenario(String id, Action action) throws Exception {
        long before = System.currentTimeMillis();
        try {
            control(0, 0);
            action.run(id);
        }
        catch (Throwable failure) {
            write("scenarios/" + id + "/failure.json", Map.of("scenario_id", id, "exception", failure
                .toString(), "stack_trace", stackTrace(failure)));
            try {
                write("scenarios/" + id + "/failure-status.json", rest("GET", "/connectors/" + id + "/status", null));
            } catch (Exception ignored) {
            }
            throw failure;
        } finally {
            try {
                control(0, 0);
            } catch (Exception ignored) {
            }
            try {
                request(connectUrl + "/connectors/" + id, "DELETE", null);
            } catch (Exception ignored) {
            }
            write("scenarios/" + id + "/timeline.json", Map.of("started_at_ms", before, "finished_at_ms", System
                .currentTimeMillis()));
            saveLogs("connect-worker", connect);
        }
    }

    private void sampleMetrics(String label) throws Exception {
        // Probe from inside the worker: RMI advertises localhost; no insecure public JMX port needed.
        String source = "import javax.management.*;import javax.management.remote.*;import java.util" +
        ".*;class Probe{public static void main(String[]a)throws Exception{try(var c" +
        "=JMXConnectorFactory.connect(new JMXServiceURL(\"service:jmx:rmi:///jndi/rm" +
        "i://localhost:9999/jmxrmi\"))){var s=c.getMBeanServerConnection();var n=new" +
        " ArrayList<>(s.queryNames(null,null));n.sort(Comparator.comparing(ObjectNam" +
        "e::toString));for(var x:n){System.out.println(\"BEAN \"+x);for(var y:s.getM" +
        "BeanInfo(x).getAttributes())if(y.isReadable())try{System.out.println(\"ATTR" +
        "IBUTE \"+y.getName()+\" = \"+s.getAttribute(x,y.getName()));}catch(Exceptio" +
        "n e){System.out.println(\"ATTRIBUTE \"+y.getName()+\" = unreadable: \"+e);}" +
        "}}}}";
        Path probe = temporary.resolve("Probe.java");
        Files.writeString(probe, source, UTF_8);
        runLocal("javac", "--release", "11", "-d", temporary.toString(), probe.toString());
        connect.copyFileToContainer(MountableFile.forHostPath(temporary.resolve("Probe.class")), "/tmp/Probe.class");
        var result = connect.execInContainer("sh", "-c", "java -cp /tmp Probe");
        writeText("metrics/" + label + "-jmx.txt", "command: java -cp /tmp Probe\nexit_code: " + result.getExitCode()
            + "\n" + result.getStdout() + result.getStderr());
        assertEquals(0, result.getExitCode(), "JMX sampling must complete");
    }

    private void runLocal(String... command) throws Exception {
        var process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), UTF_8);
        if (!process.waitFor(45, TimeUnit.SECONDS) || process.exitValue() != 0) throw new IOException(Arrays
            .toString(command) + " " + output);
    }

    private String stackTrace(Throwable failure) {
        var writer = new java.io.StringWriter();
        failure.printStackTrace(new java.io.PrintWriter(writer));
        return writer.toString();
    }

    private void write(String path, Object value) throws Exception {
        writeText(path, JSON.writeValueAsString(value) + "\n");
    }

    private void writeText(String path, String value) throws Exception {
        Path target = evidence.resolve(path);
        Files.createDirectories(target.getParent());
        Files.writeString(target, redact(value), UTF_8);
    }

    private String redact(String value) {
        return value.replace("fixture-only-pinecone", "[REDACTED]").replace("fixture-only-azure", "[REDACTED]");
    }

    private void saveLogs(String name, GenericContainer<?> container) throws Exception {
        writeText("environment/" + name + ".log", container.getLogs());
    }

    @FunctionalInterface interface Action {
        void run(String id) throws Exception;
    }
}
