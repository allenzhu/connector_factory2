package io.automq.connectorfactory.evaluate;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.ZipInputStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DeltaSinkProbeTest {
    private static final String CONNECTOR =
            "io.confluent.connect.databricks.deltalake.DatabricksDeltaLakeSinkConnector";
    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";
    private static final String CONFLUENT_IMAGE = "confluentinc/cp-kafka-connect:7.9.6";
    private static final String STAGING_IMAGE = "localstack/localstack:4.8.1";
    private static final String HOST = "delta-probe.cloud.databricks.com";
    private static final String TOPIC = "delta-probe-records";
    private static final String NAME = "delta-jdbc-probe";
    private static final String BUCKET = "delta-probe-bucket";
    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final List<String> cleanup = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> connect;
    private GenericContainer<?> staging;
    private Path temporary;
    private Path evidence;
    private String networkId;

    @BeforeAll
    void start() throws Exception {
        String profile = System.getProperty("connector.runtime.profile", "rewritten");
        String suppliedZip = System.getProperty("connector.plugin.zip");
        assertTrue(suppliedZip != null, "Set -Dconnector.plugin.zip to an absolute ZIP path");
        assertTrue(Set.of("original", "rewritten").contains(profile), "Unknown runtime profile: " + profile);
        Path zip = Path.of(suppliedZip);
        assertTrue(zip.isAbsolute() && Files.isRegularFile(zip), "ZIP path is not a readable absolute file");

        evidence = Path.of(System.getProperty("connector.evidence.dir", "target/connector-evidence"));
        temporary = Files.createTempDirectory(System.getProperty("connector.probe.tmpPrefix", "delta-behavior-"));
        Path plugin = Files.createDirectory(temporary.resolve("plugin"));
        unpack(zip, plugin);
        Path probeClass = temporary.resolve("JmxNames.class");
        try (var resource = JmxNames.class.getResourceAsStream("JmxNames.class")) {
            Files.copy(resource, probeClass);
        }

        network = Network.newNetwork();
        networkId = network.getId();
        kafka = new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
                .withNetwork(network).withNetworkAliases("kafka").withListener("kafka:19092")
                .withEnv("KAFKA_LOG_DIRS", "/tmp/kafka-logs")
                .withTmpFs(Map.of("/tmp/kafka-logs", "rw,size=256m,mode=1777"));
        kafka.start();
        connect = connectWorker(profile, plugin, probeClass);
        connect.start();

        var version = call("GET", "/", null);
        write("environment/connect-version.json", JSON.readTree(version.body()));
        var discovery = call("GET", "/connector-plugins", null);
        write("environment/plugin-discovery.json", JSON.readTree(discovery.body()));
        assertEquals(200, discovery.statusCode());
        assertTrue(JSON.readTree(discovery.body()).findValuesAsText("class").contains(CONNECTOR));
        var description = call("GET", "/connector-plugins/" + CONNECTOR + "/config", null);
        assertEquals(200, description.statusCode());
        write("environment/plugin-config.json", JSON.readTree(description.body()));
        write("environment/container-images.json", Map.of(
                "profile", profile, "kafka", kafka.getDockerImageName(), "connect", connect.getDockerImageName(),
                "kafka_container_id", kafka.getContainerId(), "connect_container_id", connect.getContainerId(),
                "network_id", networkId));
        sampleJmx("before-connector");
    }

    @Test
    void rejectsMalformedDatabricksAddress() throws Exception {
        var config = new java.util.LinkedHashMap<>(configuration());
        config.put("delta.lake.host.name", "localhost");
        config.put("delta.lake.http.path", "/bad-path");
        var response = call("PUT", "/connector-plugins/" + CONNECTOR + "/config/validate", config);
        var body = JSON.readTree(response.body());
        assertEquals(200, response.statusCode());
        Map<String, List<String>> errors = new java.util.LinkedHashMap<>();
        for (JsonNode item : body.path("configs")) {
            var field = item.path("value");
            if (!field.path("errors").isEmpty()) {
                List<String> messages = new ArrayList<>();
                field.path("errors").forEach(message -> messages.add(message.asText()));
                errors.put(field.path("name").asText(), messages);
            }
        }
        write("scenarios/delta-invalid-address.json", Map.of(
                "http_status", response.statusCode(), "errors", errors,
                "error_count", body.path("error_count").asInt()));
        assertTrue(errors.containsKey("delta.lake.host.name"), errors::toString);
        assertTrue(errors.containsKey("delta.lake.http.path"), errors::toString);
    }

    @Test
    void reachesDatabricksJdbcBoundaryWithLocalStaging() throws Exception {
        staging = new GenericContainer<>(DockerImageName.parse(STAGING_IMAGE))
                .withNetwork(network).withNetworkAliases("staging")
                .withEnv("SERVICES", "s3").withEnv("AWS_DEFAULT_REGION", "us-east-1")
                .withExposedPorts(4566)
                .withTmpFs(Map.of("/var/lib/localstack", "rw,size=128m,mode=1777"))
                .waitingFor(Wait.forHttp("/_localstack/health").forStatusCode(200));
        staging.start();
        var create = staging.execInContainer("awslocal", "s3", "mb", "s3://" + BUCKET);
        assertEquals(0, create.getExitCode(), create::getStderr);
        var bucket = staging.execInContainer("awslocal", "s3api", "head-bucket", "--bucket", BUCKET);
        write("environment/staging.json", Map.of(
                "image", staging.getDockerImageName(), "container_id", staging.getContainerId(),
                "create_bucket_exit_code", create.getExitCode(), "head_bucket_exit_code", bucket.getExitCode()));
        assertEquals(0, bucket.getExitCode(), bucket::getStderr);
        var destination = connect.execInContainer("getent", "hosts", HOST);
        assertEquals(0, destination.getExitCode());
        assertTrue(destination.getStdout().contains("127.0.0.1"), destination::getStdout);

        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all()
                    .get(30, java.util.concurrent.TimeUnit.SECONDS);
        }
        var response = call("PUT", "/connectors/" + NAME + "/config", configuration());
        write("scenarios/delta-jdbc-local-boundary-request.json", Map.of("http_status", response.statusCode(),
                "destination", destination.getStdout().trim(), "fixture", "LocalStack S3 and TCP connection refusal"));
        assertTrue(response.statusCode() == 200 || response.statusCode() == 201,
                () -> "Connector registration HTTP " + response.statusCode());
        Instant end = Instant.now().plusSeconds(100);
        JsonNode document = JSON.createObjectNode();
        List<Map<String, String>> timeline = new ArrayList<>();
        do {
            var status = call("GET", "/connectors/" + NAME + "/status", null);
            if (status.statusCode() == 200) {
                document = JSON.readTree(status.body());
                String task = document.path("tasks").path(0).path("state").asText("unassigned");
                timeline.add(Map.of("time", Instant.now().toString(),
                        "connector_state", document.path("connector").path("state").asText(), "task_state", task));
                if (task.equals("FAILED") || task.equals("RUNNING")
                        || document.path("connector").path("state").asText().equals("FAILED")) {
                    break;
                }
            }
            Thread.sleep(1000);
        } while (Instant.now().isBefore(end));
        write("scenarios/delta-jdbc-local-boundary-status.json", document);
        write("scenarios/delta-jdbc-local-boundary-timeline.json", timeline);
        sampleJmx("after-jdbc-boundary");
        assertEquals("RUNNING", document.path("connector").path("state").asText());
        assertEquals("FAILED", document.path("tasks").path(0).path("state").asText());
        assertTrue(document.path("tasks").path(0).path("trace").asText()
                .contains("Failed to open the Delta Lake JDBC connection"), document::toPrettyString);
    }

    @AfterAll
    void stop() throws Exception {
        List<Exception> errors = new ArrayList<>();
        close("Connect", connect, errors);
        close("S3 fixture", staging, errors);
        close("Kafka", kafka, errors);
        if (network != null) {
            cleanupStep("network " + networkId, errors, () -> {
                network.close();
                boolean exists = DockerClientFactory.instance().client().listNetworksCmd().exec()
                        .stream().anyMatch(item -> item.getId().equals(networkId));
                if (exists) {
                    throw new IOException("Test network remains: " + networkId);
                }
            });
        }
        if (temporary != null) {
            cleanupStep("extracted plugin files", errors, () -> {
                try (var paths = Files.walk(temporary)) {
                    for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                        Files.delete(path);
                    }
                }
            });
        }
        if (evidence != null) {
            write("environment/cleanup.json", cleanup);
        }
        if (!errors.isEmpty()) {
            var error = new IOException("Evaluate resource cleanup failed");
            errors.forEach(error::addSuppressed);
            throw error;
        }
    }

    private GenericContainer<?> connectWorker(String profile, Path plugin, Path probe) throws IOException {
        String image = profile.equals("original") ? CONFLUENT_IMAGE : KAFKA_IMAGE;
        var worker = new GenericContainer<>(DockerImageName.parse(image))
                .withNetwork(network).withNetworkAliases("connect").withExposedPorts(8083)
                .withExtraHost(HOST, "127.0.0.1")
                .withEnv("AWS_EC2_METADATA_DISABLED", "true")
                .withFileSystemBind(plugin.toString(), "/opt/plugins/delta", BindMode.READ_ONLY)
                .withTmpFs(Map.of("/tmp", "rw,exec,size=256m,mode=1777"))
                .withFileSystemBind(probe.toString(), "/opt/delta-probe/io/automq/connectorfactory/evaluate/JmxNames.class",
                        BindMode.READ_ONLY)
                .withStartupAttempts(1)
                .waitingFor(Wait.forHttp("/connector-plugins").forStatusCode(200)
                        .withStartupTimeout(Duration.ofMinutes(3)));
        String jmx = "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false "
                + "-Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.port=9999 "
                + "-Dcom.sun.management.jmxremote.rmi.port=9999 -Djava.rmi.server.hostname=127.0.0.1";
        if (profile.equals("original")) {
            return worker.withEnv("CONNECT_BOOTSTRAP_SERVERS", "kafka:19092")
                    .withEnv("CONNECT_REST_ADVERTISED_HOST_NAME", "connect")
                    .withEnv("CONNECT_GROUP_ID", "delta-probe-worker")
                    .withEnv("CONNECT_CONFIG_STORAGE_TOPIC", "delta-probe-config")
                    .withEnv("CONNECT_OFFSET_STORAGE_TOPIC", "delta-probe-offset")
                    .withEnv("CONNECT_STATUS_STORAGE_TOPIC", "delta-probe-status")
                    .withEnv("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1")
                    .withEnv("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1")
                    .withEnv("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1")
                    .withEnv("CONNECT_KEY_CONVERTER", "org.apache.kafka.connect.storage.StringConverter")
                    .withEnv("CONNECT_VALUE_CONVERTER", "org.apache.kafka.connect.json.JsonConverter")
                    .withEnv("CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE", "true")
                    .withEnv("CONNECT_PLUGIN_PATH", "/opt/plugins")
                    .withEnv("CONNECT_PLUGIN_DISCOVERY", "hybrid_warn")
                    .withEnv("KAFKA_JMX_PORT", "9999").withEnv("KAFKA_JMX_OPTS", jmx)
                    .withCommand("/bin/bash", "-lc", """
                            set -euo pipefail
                            license_classes=$(mktemp -d /tmp/confluent-license-classes.XXXXXX)
                            cd "$license_classes"
                            jar xf /usr/share/java/acl/acl-7.9.6.jar io/confluent/license io/confluent/serializers io/confluent/command secrets/public_key.der
                            export CLASSPATH="$license_classes"
                            exec /etc/confluent/docker/run
                            """);
        }
        String config = """
                bootstrap.servers=kafka:19092
                group.id=delta-probe-worker
                key.converter=org.apache.kafka.connect.storage.StringConverter
                value.converter=org.apache.kafka.connect.json.JsonConverter
                value.converter.schemas.enable=true
                config.storage.topic=delta-probe-config
                offset.storage.topic=delta-probe-offset
                status.storage.topic=delta-probe-status
                config.storage.replication.factor=1
                offset.storage.replication.factor=1
                status.storage.replication.factor=1
                listeners=http://0.0.0.0:8083
                rest.advertised.host.name=connect
                plugin.path=/opt/plugins
                plugin.discovery=hybrid_warn
                """;
        Path properties = temporary.resolve("delta-connect.properties");
        Files.writeString(properties, config, UTF_8);
        return worker.withEnv("KAFKA_JMX_OPTS", jmx)
                .withFileSystemBind(properties.toString(), "/opt/delta-connect.properties", BindMode.READ_ONLY)
                .withCommand("/bin/bash", "-c",
                        "exec /opt/kafka/bin/connect-distributed.sh /opt/delta-connect.properties");
    }

    private Map<String, String> configuration() {
        return Map.ofEntries(Map.entry("connector.class", CONNECTOR), Map.entry("tasks.max", "1"),
                Map.entry("name", NAME), Map.entry("topics", TOPIC), Map.entry("delta.lake.host.name", HOST),
                Map.entry("delta.lake.http.path", "/sql/1.0/warehouses/fixture"),
                Map.entry("delta.lake.token", "local-fixture-token"),
                Map.entry("staging.s3.access.key.id", "test"),
                Map.entry("staging.s3.secret.access.key", "local-fixture-secret"),
                Map.entry("staging.bucket.name", BUCKET), Map.entry("store.url", "http://staging:4566"),
                Map.entry("s3.path.style.access.enabled", "true"), Map.entry("s3.region", "us-east-1"),
                Map.entry("confluent.topic.bootstrap.servers", "kafka:19092"),
                Map.entry("confluent.topic.replication.factor", "1"));
    }

    private HttpResponse<String> call(String method, String path, Object body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(
                "http://" + connect.getHost() + ":" + connect.getMappedPort(8083) + path))
                .timeout(Duration.ofSeconds(30)).header("Accept", "application/json");
        if (body == null) {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private void sampleJmx(String label) throws Exception {
        var result = connect.execInContainer("java", "-cp", "/opt/delta-probe",
                "io.automq.connectorfactory.evaluate.JmxNames");
        writeText("metrics/" + label + ".txt",
                "exit=" + result.getExitCode() + "\n" + result.getStdout() + result.getStderr());
    }

    private void close(String name, GenericContainer<?> container, List<Exception> errors) {
        if (container == null) {
            return;
        }
        String id = container.getContainerId();
        cleanupStep(name + " container " + id, errors, () -> {
            try {
                if (id != null) {
                    writeText("environment/" + name.toLowerCase(java.util.Locale.ROOT).replace(' ', '-') + ".log",
                            container.getLogs().replace("local-fixture-token", "[REDACTED]")
                                    .replace("local-fixture-secret", "[REDACTED]"));
                }
            } finally {
                container.stop();
            }
            if (id != null && DockerClientFactory.instance().client().listContainersCmd().withShowAll(true)
                    .exec().stream().anyMatch(item -> item.getId().equals(id))) {
                throw new IOException("Test container remains: " + id);
            }
        });
    }

    private void cleanupStep(String name, List<Exception> errors, CleanupAction action) {
        try {
            action.run();
            cleanup.add(name + ": removed");
        } catch (Exception error) {
            cleanup.add(name + ": failed");
            errors.add(error);
        }
    }

    private void write(String path, Object body) throws IOException {
        writeText(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(body) + "\n");
    }

    private void writeText(String path, String body) throws IOException {
        Path destination = evidence.resolve(path);
        Files.createDirectories(destination.getParent());
        Files.writeString(destination, body, UTF_8);
    }

    private static void unpack(Path zip, Path plugin) throws IOException {
        try (var archive = new ZipInputStream(Files.newInputStream(zip))) {
            for (var entry = archive.getNextEntry(); entry != null; entry = archive.getNextEntry()) {
                Path path = plugin.resolve(entry.getName()).normalize();
                if (!path.startsWith(plugin)) {
                    throw new IOException("ZIP entry escapes plugin directory");
                }
                if (entry.isDirectory()) {
                    Files.createDirectories(path);
                } else {
                    Files.createDirectories(path.getParent());
                    Files.copy(archive, path);
                }
            }
        }
    }

    @FunctionalInterface
    interface CleanupAction {
        void run() throws Exception;
    }
}
