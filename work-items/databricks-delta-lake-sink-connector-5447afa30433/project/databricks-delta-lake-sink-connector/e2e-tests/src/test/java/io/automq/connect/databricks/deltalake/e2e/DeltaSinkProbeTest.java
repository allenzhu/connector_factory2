package io.automq.connect.databricks.deltalake.e2e;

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
import java.util.LinkedHashMap;
import java.util.concurrent.TimeUnit;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.ZipInputStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DeltaSinkProbeTest {
    private static final String CONNECTOR =
            "io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkConnector";
    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";
    private static final String STAGING_IMAGE = "localstack/localstack:4.8.1";
    private static final String HOST = "delta-probe.cloud.databricks.com";
    private static final String TOPIC = "delta_probe_records";
    private static final String TABLE = "delta_probe_table";
    private static final String NAME = "delta-jdbc-probe";
    private static final String BUCKET = "delta-probe-bucket";
    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpClient client =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final List<String> cleanup = new ArrayList<>();
    private Network network;
    private KafkaContainer kafka;
    private GenericContainer<?> connect;
    private GenericContainer<?> staging;
    private GenericContainer<?> warehouse;
    private Path trustStore;
    private Path plugin;
    private Path probeClass;
    private String warehouseIp;
    private Path temporary;
    private Path evidence;
    private String networkId;

    @BeforeAll
    void start() throws Exception {
        String profile = System.getProperty("connector.runtime.profile", "rewritten");
        String suppliedZip = System.getProperty("connector.plugin.zip");
        assertTrue(suppliedZip != null, "Set -Dconnector.plugin.zip to an absolute ZIP path");
        assertEquals(
                "rewritten", profile, "The migrated tests use the Apache Kafka Connect runtime");
        Path zip = Path.of(suppliedZip);
        assertTrue(
                zip.isAbsolute() && Files.isRegularFile(zip),
                "ZIP path is not a readable absolute file");

        evidence =
                Path.of(System.getProperty("connector.evidence.dir", "target/connector-evidence"));
        temporary =
                Files.createTempDirectory(
                        System.getProperty("connector.probe.tmpPrefix", "delta-behavior-"));
        plugin = Files.createDirectory(temporary.resolve("plugin"));
        unpack(zip, plugin);
        probeClass = temporary.resolve("JmxNames.class");
        try (var resource = JmxNames.class.getResourceAsStream("JmxNames.class")) {
            Files.copy(resource, probeClass);
        }

        network = Network.newNetwork();
        networkId = network.getId();
        kafka =
                new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("kafka")
                        .withListener("kafka:19092")
                        .withEnv("KAFKA_LOG_DIRS", "/tmp/kafka-logs")
                        .withTmpFs(Map.of("/tmp/kafka-logs", "rw,size=256m,mode=1777"));
        kafka.start();
        startStorage();
        startWarehouse();
        connect = connectWorker(plugin, probeClass);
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
        write(
                "environment/container-images.json",
                Map.of(
                        "profile",
                        profile,
                        "kafka",
                        kafka.getDockerImageName(),
                        "connect",
                        connect.getDockerImageName(),
                        "kafka_container_id",
                        kafka.getContainerId(),
                        "connect_container_id",
                        connect.getContainerId(),
                        "network_id",
                        networkId,
                        "warehouse_container_id",
                        warehouse.getContainerId(),
                        "warehouse_image",
                        warehouse.getDockerImageName()));
        configureDiagnosticLoggers("initial");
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
        write(
                "scenarios/delta-invalid-address.json",
                Map.of(
                        "http_status",
                        response.statusCode(),
                        "errors",
                        errors,
                        "error_count",
                        body.path("error_count").asInt()));
        assertTrue(errors.containsKey("delta.lake.host.name"), errors::toString);
        assertTrue(errors.containsKey("delta.lake.http.path"), errors::toString);
    }

    private void startStorage() throws Exception {
        staging =
                new GenericContainer<>(DockerImageName.parse(STAGING_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("staging")
                        .withEnv("SERVICES", "s3")
                        .withEnv("AWS_DEFAULT_REGION", "us-east-1")
                        .withExposedPorts(4566)
                        .withTmpFs(Map.of("/var/lib/localstack", "rw,size=128m,mode=1777"))
                        .waitingFor(Wait.forHttp("/_localstack/health").forStatusCode(200));
        staging.start();
        var create = staging.execInContainer("awslocal", "s3", "mb", "s3://" + BUCKET);
        assertEquals(0, create.getExitCode(), create::getStderr);
        var bucket =
                staging.execInContainer("awslocal", "s3api", "head-bucket", "--bucket", BUCKET);
        write(
                "environment/staging.json",
                Map.of(
                        "image",
                        staging.getDockerImageName(),
                        "container_id",
                        staging.getContainerId(),
                        "create_bucket_exit_code",
                        create.getExitCode(),
                        "head_bucket_exit_code",
                        bucket.getExitCode()));
        assertEquals(0, bucket.getExitCode(), bucket::getStderr);
    }

    private void startWarehouse() throws Exception {
        Path fixture = Path.of("fixture").toAbsolutePath();
        Path certificate = temporary.resolve("test-ca.pem");
        Path key = temporary.resolve("test-ca.key");
        trustStore = temporary.resolve("fixture-trust.p12");
        runCommand(
                List.of(
                        "openssl",
                        "req",
                        "-x509",
                        "-nodes",
                        "-newkey",
                        "rsa:2048",
                        "-days",
                        "2",
                        "-subj",
                        "/CN=" + HOST,
                        "-addext",
                        "subjectAltName=DNS:" + HOST + ",DNS:localhost",
                        "-keyout",
                        key.toString(),
                        "-out",
                        certificate.toString()));
        runCommand(
                List.of(
                        Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                        "-importcert",
                        "-noprompt",
                        "-storetype",
                        "PKCS12",
                        "-keystore",
                        trustStore.toString(),
                        "-storepass",
                        "fixture-test",
                        "-alias",
                        "fixture",
                        "-file",
                        certificate.toString()));

        String suppliedImage = System.getProperty("connector.fixture.image");
        this.warehouse =
                suppliedImage != null
                        ? new GenericContainer<>(DockerImageName.parse(suppliedImage))
                        : new GenericContainer<>(
                        new ImageFromDockerfile()
                                .withFileFromPath(
                                        "Dockerfile", fixture.resolve("Dockerfile"))
                                .withFileFromPath(
                                        "requirements.txt",
                                        fixture.resolve("requirements.txt")));
        warehouse
                .withNetwork(network)
                .withNetworkAliases(HOST)
                .withExposedPorts(443)
                .withEnv("S3_ENDPOINT", "http://staging:4566")
                .withEnv("AWS_DEFAULT_REGION", "us-east-1")
                .withEnv("DELTA_ROOT", "/delta-tables")
                .withEnv("PYTHONDONTWRITEBYTECODE", "1")
                .withEnv("CERT_FILE", "/fixture-tls/cert.pem")
                .withEnv("KEY_FILE", "/fixture-tls/key.pem")
                .withFileSystemBind(fixture.toString(), "/fixture-code", BindMode.READ_ONLY)
                .withFileSystemBind(
                        certificate.toString(), "/fixture-tls/cert.pem", BindMode.READ_ONLY)
                .withFileSystemBind(key.toString(), "/fixture-tls/key.pem", BindMode.READ_ONLY)
                .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(2)));
        warehouse.start();
        warehouseIp =
                warehouse
                        .getContainerInfo()
                        .getNetworkSettings()
                        .getNetworks()
                        .values()
                        .iterator()
                        .next()
                        .getIpAddress();
        assertTrue(warehouseIp != null && !warehouseIp.isBlank());
        write("environment/warehouse-health.json", fixtureCall("/health", null));
    }

    private static void runCommand(List<String> command) throws Exception {
        var process = new ProcessBuilder(command).redirectErrorStream(true).start();
        var output = new String(process.getInputStream().readAllBytes(), UTF_8);
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Timed out preparing fixture TLS");
        assertEquals(0, process.exitValue(), output);
    }

    @Test
    void writesParquetToDeltaAndRecovers() throws Exception {
        var destination = connect.execInContainer("getent", "hosts", HOST);
        assertEquals(0, destination.getExitCode());
        assertEquals(warehouseIp, destination.getStdout().strip().split("\\s+")[0]);
        write(
                "environment/warehouse-dns.txt.json",
                Map.of("hostname", HOST, "address", warehouseIp));

        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 2, (short) 1)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
            register();
            JsonNode started =
                    await("Task start", this::connectorStatus, DeltaSinkProbeTest::twoTasksRunning);
            write(
                    "scenarios/delta-task-start.json",
                    Map.of("status", started, "warehouse", fixtureCall("/state", null)));
            var assignment =
                    await(
                            "partition assignments",
                            () -> assignment(admin),
                            result ->
                                    result.size() == 2
                                            && result.values().stream()
                                            .allMatch(
                                                    partitions -> partitions.size() == 1));
            write("scenarios/delta-task-assignment.json", assignment);
            sampleJmx("tasks-idle");

            send(0, 101, "alpha");
            send(0, 102, "beta");
            send(1, 201, "gamma");
            var written =
                    await(
                            "visible Delta rows",
                            () -> fixtureCall("/state", null),
                            snapshot -> tableRows(snapshot).size() >= 3);
            assertRows(written, Map.of(101, "alpha", 102, "beta", 201, "gamma"));
            var firstOffsets =
                    await(
                            "initial group offsets",
                            () -> offsets(admin),
                            values -> values.equals(Map.of("0", 2L, "1", 1L)));
            var firstStage = stagingInventory();
            assertTrue(firstStage.path("Contents").size() >= 2, firstStage::toPrettyString);
            write(
                    "scenarios/delta-initial-write.json",
                    Map.of(
                            "warehouse",
                            written,
                            "offsets",
                            firstOffsets,
                            "staging",
                            firstStage,
                            "input",
                            List.of(
                                    record(0, 101, "alpha"),
                                    record(0, 102, "beta"),
                                    record(1, 201, "gamma"))));
            sampleJmx("after-initial-write");

            var restart =
                    call(
                            "POST",
                            "/connectors/" + NAME + "/restart?includeTasks=true&onlyFailed=false",
                            null);
            assertTrue(Set.of(200, 202, 204).contains(restart.statusCode()), restart::body);
            await("task restart", this::connectorStatus, DeltaSinkProbeTest::twoTasksRunning);
            send(0, 103, "delta");
            var resumed =
                    await(
                            "Delta rows after task restart",
                            () -> fixtureCall("/state", null),
                            snapshot -> tableRows(snapshot).size() >= 4);
            assertRows(resumed, Map.of(101, "alpha", 102, "beta", 201, "gamma", 103, "delta"));
            var resumedOffsets =
                    await(
                            "offset after task restart",
                            () -> offsets(admin),
                            values -> values.equals(Map.of("0", 3L, "1", 1L)));
            write(
                    "scenarios/delta-offset-recovery.json",
                    Map.of(
                            "http_status",
                            restart.statusCode(),
                            "offsets_before",
                            firstOffsets,
                            "offsets_after",
                            resumedOffsets,
                            "warehouse",
                            resumed,
                            "connector_status",
                            connectorStatus()));
            verifiesExtendedBehavior(admin, written, resumed);
        }
    }

    private void verifiesExtendedBehavior(Admin admin, JsonNode initial, JsonNode resumed)
            throws Exception {
        verifyDeliveryOrder(initial);
        var rows =
                new LinkedHashMap<>(Map.of(101, "alpha", 102, "beta", 201, "gamma", 103, "delta"));

        fixtureCall("/control/fault", Map.of("mode", "before_commit", "count", 1));
        send(0, 104, "retry-before");
        rows.put(104, "retry-before");
        var recovered =
                await(
                        "COPY retry before commit",
                        () -> fixtureCall("/state", null),
                        snapshot ->
                                tableRows(snapshot).size() == 5
                                        && hasCopyFailure(snapshot, "before_commit"));
        assertRows(recovered, rows);
        var afterRetryOffsets =
                await(
                        "retry before commit offsets",
                        () -> offsets(admin),
                        values -> values.equals(Map.of("0", 4L, "1", 1L)));
        write(
                "scenarios/delta-error-retry.json",
                Map.of(
                        "warehouse",
                        recovered,
                        "offsets",
                        afterRetryOffsets,
                        "connector_status",
                        connectorStatus()));
        sampleJmx("after-retriable-error");

        fixtureCall("/control/fault", Map.of("mode", "after_commit", "count", 1));
        send(0, 105, "retry-after");
        rows.put(105, "retry-after");
        var afterFailure =
                await(
                        "COPY replay after committed response failure",
                        () -> fixtureCall("/state", null),
                        snapshot ->
                                tableRows(snapshot).size() == 6
                                        && hasCopyFailure(snapshot, "after_commit")
                                        && replayedCopy(snapshot));
        assertRows(afterFailure, rows);
        var afterFailureOffsets =
                await(
                        "recovered external system offsets",
                        () -> offsets(admin),
                        values -> values.equals(Map.of("0", 5L, "1", 1L)));
        write(
                "scenarios/delta-external-recovery.json",
                Map.of(
                        "warehouse",
                        afterFailure,
                        "offsets",
                        afterFailureOffsets,
                        "connector_status",
                        connectorStatus(),
                        "previous_offset_recovery",
                        resumed));

        var previousCopyCount = countCopyRequests(afterFailure);
        fixtureCall("/control/fault", Map.of("mode", "delay", "count", 1, "delay_seconds", 8));
        send(0, 106, "batch-first");
        send(0, 107, "batch-second");
        send(0, 108, "batch-third");
        rows.putAll(Map.of(106, "batch-first", 107, "batch-second", 108, "batch-third"));
        var inFlight =
                await(
                        "delayed COPY in progress",
                        () -> fixtureCall("/state", null),
                        snapshot -> countCopyRequests(snapshot) > previousCopyCount);
        assertEquals(6, tableRows(inFlight).size(), inFlight::toPrettyString);
        var lagging = offsets(admin);
        assertEquals(5L, lagging.get("0"), lagging::toString);
        var drained =
                await(
                        "batch backlog drains",
                        () -> fixtureCall("/state", null),
                        snapshot -> tableRows(snapshot).size() == 9);
        assertRows(drained, rows);
        var drainedOffsets =
                await(
                        "offset after draining",
                        () -> offsets(admin),
                        values -> values.equals(Map.of("0", 8L, "1", 1L)));
        write(
                "scenarios/delta-batching-backpressure.json",
                Map.of(
                        "warehouse_inflight",
                        inFlight,
                        "warehouse_drained",
                        drained,
                        "offsets_inflight",
                        lagging,
                        "offsets_drained",
                        drainedOffsets));
        sampleJmx("after-draining");

        var previousWorker = connect.getContainerId();
        writeText("environment/connect-before-worker-restart.log", redact(connect.getLogs()));
        connect.stop();
        cleanup.add(
                "previous Connect container " + previousWorker + ": stopped for worker recovery");
        connect = connectWorker(plugin, probeClass);
        connect.start();
        var newWorker = connect.getContainerId();
        configureDiagnosticLoggers("replacement");
        assertTrue(!previousWorker.equals(newWorker));
        await(
                "replacement worker Task states",
                this::connectorStatus,
                DeltaSinkProbeTest::twoTasksRunning);
        send(1, 202, "worker-recovered");
        rows.put(202, "worker-recovered");
        var workerState =
                await(
                        "new worker resumes ingestion",
                        () -> fixtureCall("/state", null),
                        snapshot -> tableRows(snapshot).size() == 10);
        assertRows(workerState, rows);
        var workerOffsets =
                await(
                        "new worker committed offsets",
                        () -> offsets(admin),
                        values -> values.equals(Map.of("0", 8L, "1", 2L)));
        write(
                "scenarios/delta-worker-recovery.json",
                Map.of(
                        "worker_before",
                        previousWorker,
                        "worker_after",
                        newWorker,
                        "offsets_before",
                        drainedOffsets,
                        "offsets_after",
                        workerOffsets,
                        "warehouse",
                        workerState));

        String brokerId = kafka.getContainerId();
        var docker = DockerClientFactory.instance().client();
        var brokerPausedAt = Instant.now();
        docker.pauseContainerCmd(brokerId).exec();
        try {
            Thread.sleep(6500);
        } finally {
            docker.unpauseContainerCmd(brokerId).exec();
        }
        var brokerUnpausedAt = Instant.now();
        send(1, 203, "broker-recovered");
        rows.put(203, "broker-recovered");
        var afterBrokerOutage =
                await(
                        "ingestion after broker stall",
                        () -> fixtureCall("/state", null),
                        snapshot -> tableRows(snapshot).size() == 11);
        assertRows(afterBrokerOutage, rows);
        var brokerOffsets =
                await(
                        "commit after broker stall",
                        () -> offsets(admin),
                        values -> values.equals(Map.of("0", 8L, "1", 3L)));
        write(
                "scenarios/delta-kafka-recovery.json",
                Map.of(
                        "broker",
                        brokerId,
                        "paused_at",
                        brokerPausedAt.toString(),
                        "resumed_at",
                        brokerUnpausedAt.toString(),
                        "offsets_before",
                        workerOffsets,
                        "offsets_after",
                        brokerOffsets,
                        "warehouse",
                        afterBrokerOutage,
                        "connector_status",
                        connectorStatus()));

        send(1, 204, "schema-change", "added-column");
        var schemaRejected =
                await(
                        "existing target rejects unmerged columns",
                        this::connectorStatus,
                        DeltaSinkProbeTest::hasFailedTask);
        var afterSchema = fixtureCall("/state", null);
        var rejectedBeforeCommit =
                hasCopyFailureContaining(afterSchema, "COPY schema merge is disabled");
        JsonNode finalCopy = JSON.createObjectNode();
        for (var rpc : afterSchema.path("rpc")) {
            if (rpc.path("sql").asText().startsWith("COPY INTO")) {
                finalCopy = rpc;
            }
        }
        assertEquals("error", finalCopy.path("result").asText(), finalCopy::toPrettyString);
        assertTrue(
                !finalCopy
                        .path("sql")
                        .asText()
                        .toLowerCase(java.util.Locale.ROOT)
                        .contains("mergeschema"),
                finalCopy::toPrettyString);
        write(
                "scenarios/delta-schema-evolution.json",
                Map.of(
                        "expected_sql_merge",
                        false,
                        "status",
                        schemaRejected,
                        "schema_before",
                        tableSchema(afterBrokerOutage),
                        "schema_after",
                        tableSchema(afterSchema),
                        "warehouse",
                        afterSchema,
                        "offsets_before",
                        brokerOffsets,
                        "offsets_after",
                        offsets(admin),
                        "rejected_before_commit",
                        rejectedBeforeCommit,
                        "copy_rpc",
                        finalCopy));
        assertTrue(rejectedBeforeCommit, afterSchema::toPrettyString);
        assertEquals(tableSchema(afterBrokerOutage), tableSchema(afterSchema));
        assertRows(afterSchema, rows);
        sampleJmx("after-schema-error");
    }

    private void verifyDeliveryOrder(JsonNode initial) throws IOException {
        var parquetOrder = new java.util.TreeMap<String, List<Integer>>();
        for (var event : fixtureEvents(initial)) {
            event.path("ids_by_file")
                    .fields()
                    .forEachRemaining(
                            entry -> {
                                List<Integer> ids = new ArrayList<>();
                                for (var id : entry.getValue()) {
                                    ids.add(id.asInt());
                                }
                                parquetOrder.put(entry.getKey(), ids);
                            });
        }
        var partitionZero =
                parquetOrder.entrySet().stream()
                        .filter(item -> item.getKey().contains("partition=0/"))
                        .flatMap(item -> item.getValue().stream())
                        .toList();
        var partitionOne =
                parquetOrder.entrySet().stream()
                        .filter(item -> item.getKey().contains("partition=1/"))
                        .flatMap(item -> item.getValue().stream())
                        .toList();
        write(
                "scenarios/delta-delivery-ordering.json",
                Map.of(
                        "parquet_files",
                        parquetOrder,
                        "partition_0",
                        partitionZero,
                        "partition_1",
                        partitionOne));
        assertEquals(List.of(101, 102), partitionZero);
        assertEquals(List.of(201), partitionOne);
    }

    private static JsonNode fixtureEvents(JsonNode snapshot) {
        return snapshot.path("backend").path("events");
    }

    private static boolean hasCopyFailure(JsonNode snapshot, String phase) {
        for (var event : fixtureEvents(snapshot)) {
            if (event.path("event").asText().equals("copy_failed")
                    && event.path("phase").asText().equals(phase)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasCopyFailureContaining(JsonNode snapshot, String message) {
        for (var event : fixtureEvents(snapshot)) {
            if (event.path("event").asText().equals("copy_failed")
                    && event.path("error").asText().contains(message)) {
                return true;
            }
        }
        return false;
    }

    private static long countCopyRequests(JsonNode snapshot) {
        return java.util.stream.StreamSupport.stream(fixtureEvents(snapshot).spliterator(), false)
                .filter(event -> event.path("event").asText().equals("copy_started"))
                .count();
    }

    private static boolean replayedCopy(JsonNode snapshot) {
        String committedFile = null;
        boolean failed = false;
        for (var event : fixtureEvents(snapshot)) {
            if (event.path("event").asText().equals("copy_committed")) {
                for (var files = event.path("ids_by_file").fields(); files.hasNext(); ) {
                    var entry = files.next();
                    for (var id : entry.getValue()) {
                        if (id.asInt() == 105) {
                            committedFile = entry.getKey();
                        }
                    }
                }
            } else if (event.path("event").asText().equals("copy_failed")
                    && event.path("phase").asText().equals("after_commit")) {
                failed = committedFile != null;
            } else if (failed && event.path("event").asText().equals("copy_skipped")) {
                for (var source : event.path("skipped_files")) {
                    if (source.asText().equals(committedFile)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static boolean hasFailedTask(JsonNode status) {
        for (var task : status.path("tasks")) {
            if (task.path("state").asText().equals("FAILED")) {
                return true;
            }
        }
        return false;
    }

    private static JsonNode tableSchema(JsonNode snapshot) {
        var tables = snapshot.path("backend").path("tables");
        for (var table = tables.fields(); table.hasNext(); ) {
            var current = table.next();
            if (current.getKey().endsWith(TABLE)) {
                return current.getValue().path("schema");
            }
        }
        return JSON.createObjectNode();
    }

    private void register() throws Exception {
        var result = call("PUT", "/connectors/" + NAME + "/config", configuration());
        write("scenarios/delta-register.json", Map.of("http_status", result.statusCode()));
        assertTrue(Set.of(200, 201).contains(result.statusCode()), () -> redact(result.body()));
    }

    private JsonNode connectorStatus() throws Exception {
        var result = call("GET", "/connectors/" + NAME + "/status", null);
        return result.statusCode() == 200 ? JSON.readTree(result.body()) : JSON.createObjectNode();
    }

    private static boolean twoTasksRunning(JsonNode status) {
        if (!status.path("connector").path("state").asText().equals("RUNNING")
                || status.path("tasks").size() != 2) {
            return false;
        }
        for (JsonNode task : status.path("tasks")) {
            if (!task.path("state").asText().equals("RUNNING")) {
                return false;
            }
        }
        return true;
    }

    private Map<String, List<Integer>> assignment(Admin admin) throws Exception {
        var group =
                admin.describeConsumerGroups(List.of("connect-" + NAME))
                        .all()
                        .get(8, TimeUnit.SECONDS)
                        .get("connect-" + NAME);
        Map<String, List<Integer>> result = new LinkedHashMap<>();
        for (var member : group.members()) {
            List<Integer> partitions =
                    member.assignment().topicPartitions().stream()
                            .filter(partition -> partition.topic().equals(TOPIC))
                            .map(TopicPartition::partition)
                            .sorted()
                            .toList();
            result.put(member.clientId(), partitions);
        }
        return result;
    }

    private static Map<String, Long> offsets(Admin admin) throws Exception {
        var published =
                admin.listConsumerGroupOffsets("connect-" + NAME)
                        .partitionsToOffsetAndMetadata()
                        .get(8, TimeUnit.SECONDS);
        Map<String, Long> result = new LinkedHashMap<>();
        published.forEach(
                (partition, offset) -> {
                    if (partition.topic().equals(TOPIC)) {
                        result.put(Integer.toString(partition.partition()), offset.offset());
                    }
                });
        return result;
    }

    private void send(int partition, int id, String message) throws Exception {
        send(partition, id, message, null);
    }

    private void send(int partition, int id, String message, String extra) throws Exception {
        var fields =
                new ArrayList<>(
                        List.of(
                                Map.of("field", "id", "type", "int32", "optional", false),
                                Map.of("field", "message", "type", "string", "optional", false)));
        Map<String, Object> payload = new LinkedHashMap<>(Map.of("id", id, "message", message));
        if (extra != null) {
            fields.add(Map.of("field", "extra", "type", "string", "optional", true));
            payload.put("extra", extra);
        }
        var schema =
                Map.of(
                        "type",
                        "struct",
                        "optional",
                        false,
                        "name",
                        "demo.delta.Record",
                        "fields",
                        fields);
        var value = Map.of("schema", schema, "payload", payload);
        try (var producer =
                    new KafkaProducer<String, String>(
                            Map.of(
                                    "bootstrap.servers",
                                    kafka.getBootstrapServers(),
                                    "key.serializer",
                                    StringSerializer.class.getName(),
                                    "value.serializer",
                                    StringSerializer.class.getName(),
                                    "max.block.ms",
                                    8000,
                                    "request.timeout.ms",
                                    8000,
                                    "delivery.timeout.ms",
                                    18000))) {
            producer.send(
                    new ProducerRecord<>(
                            TOPIC,
                            partition,
                            Integer.toString(id),
                            JSON.writeValueAsString(value)))
                    .get(20, TimeUnit.SECONDS);
        }
    }

    private static Map<String, Object> record(int partition, int id, String message) {
        return Map.of("partition", partition, "id", id, "message", message);
    }

    private JsonNode fixtureCall(String path, Object body) throws Exception {
        var command =
                """
                        import os, ssl, sys, urllib.request
                        url = 'https://localhost:443' + sys.argv[1]
                        data = None if len(sys.argv) < 3 else sys.argv[2].encode()
                        request = urllib.request.Request(url, data=data, headers={'Content-Type':'application/json'})
                        tls = ssl.create_default_context(cafile=os.environ["CERT_FILE"])
                        with urllib.request.urlopen(request, context=tls, timeout=5) as response:
                            print(response.read().decode())
                        """;
        var response =
                body == null
                        ? warehouse.execInContainer("python", "-c", command, path)
                        : warehouse.execInContainer(
                        "python", "-c", command, path, JSON.writeValueAsString(body));
        assertEquals(0, response.getExitCode(), response::getStderr);
        return JSON.readTree(response.getStdout());
    }

    private JsonNode stagingInventory() throws Exception {
        var listing =
                staging.execInContainer("awslocal", "s3api", "list-objects-v2", "--bucket", BUCKET);
        assertEquals(0, listing.getExitCode(), listing::getStderr);
        return JSON.readTree(listing.getStdout());
    }

    private static JsonNode tableRows(JsonNode snapshot) {
        var tables = snapshot.path("backend").path("tables");
        for (var table = tables.fields(); table.hasNext(); ) {
            var current = table.next();
            if (current.getKey().endsWith(TABLE)) {
                return current.getValue().path("rows");
            }
        }
        return JSON.createArrayNode();
    }

    private static void assertRows(JsonNode snapshot, Map<Integer, String> expected) {
        var rows = tableRows(snapshot);
        assertEquals(expected.size(), rows.size(), snapshot::toPrettyString);
        Map<Integer, String> actual = new LinkedHashMap<>();
        for (var row : rows) {
            int id = row.path("id").asInt();
            assertEquals(id >= 200 ? 1 : 0, row.path("partition").asInt(-1), row::toPrettyString);
            assertTrue(!actual.containsKey(id), () -> "Duplicate row " + row);
            actual.put(id, row.path("message").asText());
        }
        assertEquals(expected, actual, snapshot::toPrettyString);
    }

    private <T> T await(
            String label,
            java.util.concurrent.Callable<T> read,
            java.util.function.Predicate<T> accepted)
            throws Exception {
        Instant deadline = Instant.now().plusSeconds(90);
        T last = null;
        Exception failure = null;
        do {
            try {
                last = read.call();
                if (accepted.test(last)) {
                    return last;
                }
            } catch (Exception transientFailure) {
                failure = transientFailure;
            }
            Thread.sleep(900);
        } while (Instant.now().isBefore(deadline));
        write(
                "scenarios/delta-timeout-" + label.replace(' ', '-') + ".json",
                Map.of("label", label, "last", redact(String.valueOf(last))));
        throw new AssertionError(
                label + " not observed. Last: " + redact(String.valueOf(last)), failure);
    }

    private static String redact(String value) {
        return value.replace("local-fixture-token", "[REDACTED]")
                .replace("local-fixture-secret", "[REDACTED]");
    }

    @AfterAll
    void stop() throws Exception {
        List<Exception> errors = new ArrayList<>();
        close("Connect", connect, errors);
        close("Warehouse fixture", warehouse, errors);
        close("S3 fixture", staging, errors);
        close("Kafka", kafka, errors);
        if (network != null) {
            cleanupStep(
                    "network " + networkId,
                    errors,
                    () -> {
                        network.close();
                        boolean exists =
                                DockerClientFactory.instance()
                                        .client()
                                        .listNetworksCmd()
                                        .exec()
                                        .stream()
                                        .anyMatch(item -> item.getId().equals(networkId));
                        if (exists) {
                            throw new IOException("Test network remains: " + networkId);
                        }
                    });
        }
        if (temporary != null) {
            cleanupStep(
                    "extracted plugin files",
                    errors,
                    () -> {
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
            var error = new IOException("E2E resource cleanup failed");
            errors.forEach(error::addSuppressed);
            throw error;
        }
    }

    private GenericContainer<?> connectWorker(Path plugin, Path probe) throws IOException {
        String probeLocation =
                "/opt/delta-probe/" + JmxNames.class.getName().replace('.', '/') + ".class";
        var worker =
                new GenericContainer<>(DockerImageName.parse(KAFKA_IMAGE))
                        .withNetwork(network)
                        .withNetworkAliases("connect")
                        .withExposedPorts(8083)
                        .withExtraHost(HOST, warehouseIp)
                        .withEnv(
                                "KAFKA_OPTS",
                                "-Djavax.net.ssl.trustStore=/opt/delta-truststore.p12 "
                                        + "-Djavax.net.ssl.trustStorePassword=fixture-test")
                        .withFileSystemBind(
                                trustStore.toString(),
                                "/opt/delta-truststore.p12",
                                BindMode.READ_ONLY)
                        .withEnv("AWS_EC2_METADATA_DISABLED", "true")
                        .withFileSystemBind(
                                plugin.toString(), "/opt/plugins/delta", BindMode.READ_ONLY)
                        .withTmpFs(Map.of("/tmp", "rw,exec,size=256m,mode=1777"))
                        .withFileSystemBind(probe.toString(), probeLocation, BindMode.READ_ONLY)
                        .withStartupAttempts(1)
                        .waitingFor(
                                Wait.forHttp("/connector-plugins")
                                        .forStatusCode(200)
                                        .withStartupTimeout(Duration.ofMinutes(3)));
        String jmx =
                "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.authenticate=false"
                        + " -Dcom.sun.management.jmxremote.ssl=false"
                        + " -Dcom.sun.management.jmxremote.port=9999"
                        + " -Dcom.sun.management.jmxremote.rmi.port=9999"
                        + " -Djava.rmi.server.hostname=127.0.0.1";
        String config =
                """
                        bootstrap.servers=kafka:19092
                        group.id=delta-probe-worker
                        connector.client.config.override.policy=All
                        offset.flush.interval.ms=1500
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
                .withFileSystemBind(
                        properties.toString(), "/opt/delta-connect.properties", BindMode.READ_ONLY)
                .withCommand(
                        "/bin/bash",
                        "-c",
                        "exec /opt/kafka/bin/connect-distributed.sh /opt/delta-connect.properties");
    }

    private Map<String, String> configuration() {
        return Map.ofEntries(
                Map.entry("connector.class", CONNECTOR),
                Map.entry("tasks.max", "2"),
                Map.entry("name", NAME),
                Map.entry("topics", TOPIC),
                Map.entry("delta.lake.host.name", HOST),
                Map.entry("delta.lake.http.path", "/sql/1.0/warehouses/fixture"),
                Map.entry("delta.lake.token", "local-fixture-token"),
                Map.entry("staging.s3.access.key.id", "test"),
                Map.entry("staging.s3.secret.access.key", "local-fixture-secret"),
                Map.entry("delta.lake.table.format", TABLE),
                Map.entry("delta.lake.table.auto.create", "true"),
                Map.entry("flush.interval.ms", "3000"),
                Map.entry("consumer.override.auto.offset.reset", "earliest"),
                Map.entry("staging.bucket.name", BUCKET),
                Map.entry("store.url", "http://staging:4566"),
                Map.entry("s3.path.style.access.enabled", "true"),
                Map.entry("s3.region", "us-east-1"));
    }

    private HttpResponse<String> call(String method, String path, Object body) throws Exception {
        var request =
                HttpRequest.newBuilder(
                        URI.create(
                                "http://"
                                        + connect.getHost()
                                        + ":"
                                        + connect.getMappedPort(8083)
                                        + path))
                        .timeout(Duration.ofSeconds(30))
                        .header("Accept", "application/json");
        if (body == null) {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            request.header("Content-Type", "application/json")
                    .method(
                            method,
                            HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private void configureDiagnosticLoggers(String phase) throws Exception {
        Map<String, Integer> responses = new LinkedHashMap<>();
        for (var logger :
                List.of(
                        CONNECTOR.replace("SinkConnector", "SinkTask"),
                        "io.automq.connect.s3.shaded.S3SinkTask",
                        "io.automq.connect.s3.shaded.TopicPartitionWriter")) {
            var response = call("PUT", "/admin/loggers/" + logger, Map.of("level", "DEBUG"));
            responses.put(logger, response.statusCode());
        }
        write("metrics/logger-config-" + phase + ".json", responses);
    }

    private void sampleJmx(String label) throws Exception {
        var result =
                connect.execInContainer(
                        "java", "-cp", "/opt/delta-probe", JmxNames.class.getName());
        writeText(
                "metrics/" + label + ".txt",
                "exit=" + result.getExitCode() + "\n" + result.getStdout() + result.getStderr());
    }

    private void close(String name, GenericContainer<?> container, List<Exception> errors) {
        if (container == null) {
            return;
        }
        String id = container.getContainerId();
        cleanupStep(
                name + " container " + id,
                errors,
                () -> {
                    try {
                        if (id != null) {
                            writeText(
                                    "environment/"
                                            + name.toLowerCase(java.util.Locale.ROOT)
                                            .replace(' ', '-')
                                            + ".log",
                                    container
                                            .getLogs()
                                            .replace("local-fixture-token", "[REDACTED]")
                                            .replace("local-fixture-secret", "[REDACTED]"));
                        }
                    } finally {
                        container.stop();
                    }
                    if (id != null
                            && DockerClientFactory.instance()
                            .client()
                            .listContainersCmd()
                            .withShowAll(true)
                            .exec()
                            .stream()
                            .anyMatch(item -> item.getId().equals(id))) {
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
            for (var entry = archive.getNextEntry();
                entry != null;
                entry = archive.getNextEntry()) {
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
