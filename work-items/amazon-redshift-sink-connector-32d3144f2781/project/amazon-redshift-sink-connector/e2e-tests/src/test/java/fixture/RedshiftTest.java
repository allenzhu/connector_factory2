package fixture;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;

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
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.zip.ZipInputStream;

class RedshiftTest {
    @TempDir Path scratch;
    private static final String KAFKA = "apache/kafka:3.9.1";
    private static final String CLASS_NAME = "io.automq.connect.aws.redshift.RedshiftSinkConnector";
    private static final String CONFIG = "/connectors/rs";
    private final Path run =
        Path.of(System.getProperty("connector.evidence.dir", "target/evidence"));
    private final Path resources = Path.of("target/test-classes").toAbsolutePath();
    private final ObjectMapper json = new ObjectMapper();
    private final String password = UUID.randomUUID().toString();
    private final HttpClient http =
        HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private Network network;
    private GenericContainer<?> pg;
    private GenericContainer<?> broker;
    private GenericContainer<?> worker;
    private String endpoint;
    private final Map<String, String> config = new LinkedHashMap<>();

    private GenericContainer<?> service(String image, String alias) {
        return new GenericContainer<>(image)
            .withNetwork(network)
            .withNetworkAliases(alias)
            .withFileSystemBind(resources.toString(), "/fixtures", BindMode.READ_ONLY)
            .withTmpFs(Map.of("/tmp", "size=512m,mode=1777"))
            .withStartupTimeout(Duration.ofSeconds(90));
    }

    private void prepare() throws Exception {
        Files.createDirectories(run);
        assertEquals("rewritten", System.getProperty("connector.runtime.profile"));
        var path = Path.of(System.getProperty("connector.plugin.zip"));
        assertTrue(path.isAbsolute() && Files.isRegularFile(path));
        var plugin = Files.createDirectory(scratch.resolve("plugin"));
        try (var in = new ZipInputStream(Files.newInputStream(path))) {
            for (var entry = in.getNextEntry(); entry != null; entry = in.getNextEntry()) {
                var file = plugin.resolve(entry.getName()).normalize();
                assertTrue(file.startsWith(plugin));
                if (!entry.isDirectory()) {
                    Files.createDirectories(file.getParent());
                    Files.copy(in, file);
                }
            }
        }
        Path tls = Files.createDirectory(scratch.resolve("tls"));
        String pin = UUID.randomUUID().toString();
        Files.writeString(tls.resolve("pin"), pin);
        keytool(
            tls,
            "-genkeypair",
            "-alias",
            "server",
            "-keyalg",
            "RSA",
            "-dname",
            "CN=localhost",
            "-ext",
            "SAN=dns:localhost",
            "-validity",
            "2",
            "-keystore",
            "key.p12",
            "-storepass:file",
            "pin");
        keytool(
            tls,
            "-exportcert",
            "-alias",
            "server",
            "-file",
            "server.crt",
            "-keystore",
            "key.p12",
            "-storepass:file",
            "pin");
        keytool(
            tls,
            "-importcert",
            "-file",
            "server.crt",
            "-keystore",
            "../trust.jks",
            "-noprompt",
            "-storetype",
            "JKS",
            "-storepass:file",
            "pin");
    }

    private void keytool(Path tls, String... args) throws Exception {
        var command = new java.util.ArrayList<String>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(java.util.List.of(args));
        var process =
            new ProcessBuilder(command)
                .directory(tls.toFile())
                .redirectErrorStream(true)
                .start();
        String output =
            new String(
                process.getInputStream().readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(0, process.waitFor(), output);
    }

    private GenericContainer<?> database() {
        return service("postgres:16.4", "pg")
            .withTmpFs(Map.of("/var/lib/postgresql/data", "size=256m"))
            .withEnv("POSTGRES_PASSWORD", password)
            .withEnv("POSTGRES_INITDB_ARGS", "--auth-host=md5")
            .withCommand("-c", "password_encryption=md5", "-c", "log_statement=mod")
            .waitingFor(
                Wait.forLogMessage(
                    ".*database system is ready to accept connections.*\\n", 2));
    }

    private GenericContainer<?> kafka() {
        return service(KAFKA, "kafka")
            .withEnv("LOG_DIR", "/tmp/broker-logs")
            .withCreateContainerCmdModifier(c -> c.withEntrypoint("sh"))
            .withCommand(
                "-ec",
                "cd /opt/kafka/bin; ./kafka-storage.sh format -t $(./kafka-storage.sh"
                    + " random-uuid) -c /fixtures/broker.properties; exec"
                    + " ./kafka-server-start.sh /fixtures/broker.properties")
            .waitingFor(Wait.forLogMessage(".*Kafka Server started.*\\n", 1));
    }

    private GenericContainer<?> connect() {
        String opts =
            "-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port=9999"
                + " -Dcom.sun.management.jmxremote.rmi.port=9999"
                + " -Djava.rmi.server.hostname=127.0.0.1"
                + " -Dcom.sun.management.jmxremote.host=127.0.0.1"
                + " -Dcom.sun.management.jmxremote.authenticate=false"
                + " -Dcom.sun.management.jmxremote.ssl=false";
        return service(KAFKA, "worker")
            .withExposedPorts(8083)
            .withFileSystemBind(
                scratch.resolve("plugin").toString(), "/plugins", BindMode.READ_ONLY)
            .withFileSystemBind(
                scratch.resolve("trust.jks").toString(), "/trust.jks", BindMode.READ_ONLY)
            .withEnv("LOG_DIR", "/tmp/worker-logs")
            .withEnv("KAFKA_OPTS", "-Djavax.net.ssl.trustStore=/trust.jks")
            .withEnv(
                "KAFKA_LOG4J_OPTS", "-Dlog4j.configuration=file:/fixtures/quiet.properties")
            .withEnv("KAFKA_JMX_OPTS", opts)
            .withFileSystemBind(scratch.resolve("tls").toString(), "/tls", BindMode.READ_ONLY)
            .withCreateContainerCmdModifier(c -> c.withEntrypoint("sh"))
            .withCommand(
                "-ec",
                "java -cp /fixtures fixture.Gateway & exec env"
                    + " /opt/kafka/bin/connect-distributed.sh /fixtures/worker.properties")
            .waitingFor(Wait.forHttp("/connector-plugins").forStatusCode(200));
    }

    private String scrub(String value) {
        return value.replace(password, "[redacted]")
            .replaceAll("(?im)^.*(?:password|secret|token).*$", "[redacted]");
    }

    private void save(String file, String data) throws IOException {
        String safe = file.endsWith(".json") ? data.replace(password, "[redacted]") : scrub(data);
        Files.writeString(run.resolve(file), safe);
    }

    private void mark(String event) throws IOException {
        String line = Instant.now() + " " + scrub(event);
        System.out.println(line);
        Files.writeString(
            run.resolve("timeline.log"),
            line + "\n",
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND);
    }

    private String exec(GenericContainer<?> container, String... command) throws Exception {
        var result = container.execInContainer(command);
        assertEquals(0, result.getExitCode(), () -> scrub(result.getStderr()));
        return result.getStdout().trim();
    }

    private String sql(String query) throws Exception {
        return exec(pg, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-c", query);
    }

    private JsonNode api(String method, String route, Object body, int... expected)
        throws Exception {
        String content = body == null ? "" : json.writeValueAsString(body);
        var request =
            HttpRequest.newBuilder(URI.create(endpoint + route))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(60))
                .method(method, HttpRequest.BodyPublishers.ofString(content))
                .build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        int code = response.statusCode();
        if (route.equals("/metrics") || route.equals("/prometheus")) {
            mark(method + " " + route + " " + code + " " + response.body());
            return null;
        }
        assertTrue(
            java.util.Arrays.stream(expected).anyMatch(n -> n == code),
            () -> method + " " + route + " " + code + " " + scrub(response.body()));
        return json.readTree(response.body());
    }

    private JsonNode get(String route) throws Exception {
        return api("GET", route, null, 200);
    }

    private void sample(String id) throws Exception {
        save(
            "jmx-" + id + ".txt",
            exec(worker, "java", "-cp", "/fixtures", "fixture.MBeanSnapshot"));
        api("GET", "/metrics", null);
        api("GET", "/prometheus", null);
    }

    private void running(String label) throws Exception {
        JsonNode state = null;
        for (int i = 0; i < 90; i++) {
            state = api("GET", CONFIG + "/status", null, 200, 404);
            save(label + "-state.json", state.toPrettyString());
            if (state.at("/connector/state").asText().equals("RUNNING")
                && state.at("/tasks/0/state").asText().equals("RUNNING")
                && state.path("tasks").size() == 1
                && state.path("type").asText().equals("sink")) {
                mark(label + " " + state);
                return;
            }
            if (state.toString().contains("FAILED")) {
                break;
            }
            Thread.sleep(1000);
        }
        fail(scrub(String.valueOf(state)));
    }

    private void send(int first, int last) throws Exception {
        StringBuilder records = new StringBuilder();
        for (int id = first; id <= last; id++) {
            var fields = json.createArrayNode();
            fields.addObject().put("field", "id").put("type", "int32").put("optional", false);
            fields.addObject().put("field", "title").put("type", "string").put("optional", true);
            var payload = json.createObjectNode().put("id", id).put("title", "event-" + id);
            if (id == 2) {
                payload.putNull("title");
            }
            if (id >= 6) {
                fields.addObject().put("field", "score").put("type", "int32").put("optional", true);
                payload.put("score", id * 10);
            }
            var schema = json.createObjectNode().put("type", "struct").put("name", "event");
            schema.set("fields", fields);
            records.append(json.writeValueAsString(Map.of("schema", schema, "payload", payload)))
                .append('\n');
        }
        save("input-" + first + ".jsonl", records.toString());
        exec(
            broker,
            "sh",
            "-ec",
            "printf '%s' '"
                + records
                + "' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server"
                + " kafka:9092 --topic events --producer-property acks=all");
        mark("produced " + first + ".." + last);
    }

    private void verifyRows(String id, int count) throws Exception {
        String expected =
            java.util.stream.IntStream.rangeClosed(1, count)
                .mapToObj(i -> i + "|" + (i == 2 ? "" : "event-" + i))
                .collect(java.util.stream.Collectors.joining("\n"));
        String actual = "";
        for (int i = 0; i < 60; i++) {
            actual = sql("select id,title from events order by seq");
            if (actual.equals(expected)) {
                break;
            }
            if (i % 5 == 0) {
                running(id);
            }
            Thread.sleep(750);
        }
        save(id + "-rows.txt", actual);
        assertEquals(expected, actual);
        mark(id + " rows=" + count);
    }

    private void offsets(String id, int count) throws Exception {
        int offset = -1;
        for (int i = 0; i < 45; i++) {
            var state = get(CONFIG + "/offsets");
            save(id + "-offsets.json", state.toPrettyString());
            offset = state.at("/offsets/0/offset/kafka_offset").asInt(-1);
            if (offset == count) {
                assertEquals("events", state.at("/offsets/0/partition/kafka_topic").asText());
                assertEquals(0, state.at("/offsets/0/partition/kafka_partition").asInt(-1));
                break;
            }
            Thread.sleep(1000);
        }
        assertEquals(count, offset);
        mark(id + " committed=" + offset);
    }

    private void configure() throws Exception {
        var plugins = get("/connector-plugins");
        save("plugins.json", plugins.toPrettyString());
        assertTrue(plugins.toString().contains(CLASS_NAME));
        save("version.json", get("/").toPrettyString());
        sample("before");
        config.put("name", "rs");
        config.put("connector.class", CLASS_NAME);
        config.put("tasks.max", "1");
        config.put("topics", "events");
        config.put("aws.redshift.domain", "localhost");
        config.put("aws.redshift.port", "5439");
        config.put("aws.redshift.database", "postgres");
        config.put("aws.redshift.user", "postgres");
        config.put("aws.redshift.password", password);
        config.put("batch.size", "2");
        config.put("max.retries", "5");
        config.put("retry.backoff.ms", "3000");
        config.put("auto.evolve", "true");
        var validation =
            api("PUT", "/connector-plugins/" + CLASS_NAME + "/config/validate", config, 200);
        save("config.json", validation.toPrettyString());
        assertEquals(0, validation.path("error_count").asInt(-1));
        api("PUT", CONFIG + "/config", config, 200, 201);
        running("task-start");
        sample("idle");
        String metrics = Files.readString(run.resolve("jmx-idle.txt"));
        assertTrue(metrics.contains("kafka.connect:type=sink-task-metrics,connector=rs,task=0"));
        mark("monitoring PASS");
    }

    private void exercise() throws Exception {
        configure();
        send(1, 5);
        verifyRows("record-mapping", 5);
        assertEquals("2", sql("select id from events where title is null"));
        assertTrue(pg.getLogs().contains("VALUES ($1,$2),($3,$4)"));
        mark("record-mapping PASS");
        offsets("task-start", 5);
        mark("task-start PASS");
        mark("partition-order PASS");
        sample("loaded");
        send(6, 6);
        verifyRows("add-column", 6);
        assertEquals("1|60", sql("select count(score), max(score) from events"));
        save(
            "schema.txt",
            sql(
                "select column_name,data_type,is_nullable from information_schema.columns"
                    + " where table_name='events' order by ordinal_position"));
        mark("add-column PASS");
        send(7, 7);
        for (int n = 0; n < 40 && !sql("select is_called from tries").equals("t"); n++) {
            Thread.sleep(200);
        }
        sample("retry");
        verifyRows("transient-retry", 7);
        assertEquals("2", sql("select last_value from tries"));
        mark("transient-retry PASS tries=2");
        sample("recovered");
        sql("alter table events add constraint pause_writes check (id<>8)");
        send(8, 8);
        for (int n = 0; n < 40 && !pg.getLogs().contains("violates check constraint"); n++) {
            Thread.sleep(200);
        }
        assertTrue(pg.getLogs().contains("violates check constraint"));
        sample("db-failure");
        assertEquals("0", sql("select count(*) from events where id=8"));
        mark("database-recovery constraint rejected id=8");
        sql("alter table events drop constraint pause_writes");
        verifyRows("database-recovery", 8);
        offsets("database-recovery", 8);
        mark("database-recovery PASS");
    }

    private boolean blocked() throws Exception {
        return "1"
            .equals(
                sql(
                    "select count(*) from pg_locks where relation='events'::regclass"
                        + " and mode='ShareLock' and granted"));
    }

    private void resume() throws Exception {
        running("worker-restart");
        send(9, 9);
        verifyRows("worker-restart", 9);
        offsets("offset-resume", 9);
        mark("worker-restart PASS");
        mark("offset-resume PASS");
        var client = broker.getDockerClient();
        client.pauseContainerCmd(broker.getContainerId()).exec();
        try {
            mark("broker-resume paused");
            Thread.sleep(5000);
        } finally {
            client.unpauseContainerCmd(broker.getContainerId()).exec();
        }
        mark("broker-resume unpaused");
        send(10, 10);
        verifyRows("broker-resume", 10);
        offsets("broker-resume", 10);
        mark("broker-resume PASS");
        exec(
            pg,
            "sh",
            "-ec",
            "psql -U postgres -c 'begin; lock events in share mode; select pg_sleep(10);"
                + " commit' </dev/null >/tmp/slow.log 2>&1 &");
        for (int n = 0; n < 30 && !blocked(); n++) {
            Thread.sleep(200);
        }
        assertTrue(blocked());
        mark("batch-backpressure lock acquired");
        send(11, 16);
        assertEquals("10", sql("select count(*) from events"));
        assertTrue(blocked());
        sample("backlog");
        verifyRows("batch-backpressure", 16);
        offsets("batch-backpressure", 16);
        sample("caught-up");
        save("final.txt", sql("select id, title, score from events order by seq"));
        assertEquals("11", sql("select count(*) from events where score = id * 10"));
        mark("batch-backpressure PASS");
    }

    private void runWorker(int index) throws Exception {
        try (var current = connect()) {
            worker = current;
            worker.start();
            endpoint = "http://" + worker.getHost() + ":" + worker.getMappedPort(8083);
            try {
                if (index == 1) {
                    exercise();
                } else {
                    resume();
                }
            } finally {
                save("worker" + index + ".log", worker.getLogs());
            }
        }
    }

    @Test
    @Timeout(360)
    void redshiftContract() throws Exception {
        prepare();
        try (Network isolated = Network.newNetwork()) {
            network = isolated;
            try (var db = database();
                var kafka = kafka()) {
                pg = db;
                broker = kafka;
                db.start();
                exec(
                    db,
                    "psql",
                    "-U",
                    "postgres",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-f",
                    "/fixtures/backend.sql");
                kafka.start();
                try {
                    exec(
                        kafka,
                        "/opt/kafka/bin/kafka-topics.sh",
                        "--bootstrap-server",
                        "kafka:9092",
                        "--create",
                        "--topic",
                        "events",
                        "--partitions",
                        "1",
                        "--replication-factor",
                        "1");
                    mark("services " + KAFKA + " " + KAFKA + " postgres:16.4");
                    runWorker(1);
                    mark("first worker removed");
                    runWorker(2);
                } finally {
                    save("broker.log", broker.getLogs());
                    save("postgres.log", pg.getLogs());
                }
            }
        }
        mark("containers and network closed");
    }
}
