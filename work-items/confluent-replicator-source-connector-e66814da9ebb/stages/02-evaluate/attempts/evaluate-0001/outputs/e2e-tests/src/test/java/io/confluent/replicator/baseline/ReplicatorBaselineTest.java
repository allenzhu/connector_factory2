package io.confluent.replicator.baseline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.dockerjava.api.DockerClient;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.Locale;
import java.util.function.BooleanSupplier;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

final class ReplicatorBaselineTest {
  private static final String CONNECTOR_CLASS =
      "io.confluent.connect.replicator.ReplicatorSourceConnector";
  private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(15);

  @Test
  void originalBehaviorBaseline() throws Exception {
    Path pluginZip = requiredAbsolutePath("connector.plugin.zip");
    String profile = System.getProperty("connector.runtime.profile", "original");
    assertTrue(profile.equals("original") || profile.equals("rewritten"),
        "connector.runtime.profile must be original or rewritten");
    Path evidence = evidenceDirectory();
    Path unpacked = Files.createTempDirectory("replicator-plugin-");
    Network network = Network.newNetwork();
    GenericContainer<?> broker = null;
    GenericContainer<?> connect = null;

    try {
      Path pluginRoot = unpackPlugin(pluginZip, unpacked);
      broker = broker(profile, network);
      broker.start();
      GenericContainer<?> runningBroker = broker;
      await(Duration.ofSeconds(90), () -> execOk(runningBroker,
          kafkaTool(profile, "topics"), "--bootstrap-server", "broker:29092", "--list"));
      createTopic(broker, profile, "source.orders", 2);
      createTopic(broker, profile, "source.ordered", 1);
      createTopic(broker, profile, "source.batch", 1);

      connect = connect(profile, network, pluginRoot);
      connect.start();
      GenericContainer<?> runningConnect = connect;
      String plugins = get(connect, "/connector-plugins");
      assertTrue(plugins.contains(CONNECTOR_CLASS), "Replicator connector was not discovered");
      write(evidence, "connector-plugins.json", plugins);

      post(connect, "/connectors", connectorRequest());
      awaitRunning(connect, 2);
      write(evidence, "initial-status.json", get(connect, "/connectors/baseline-replicator/status"));

      produceWithHeaders(broker, profile, "source.orders",
          "trace:alpha|order-1|{\"amount\":10}\ntrace:beta|order-2|{\"amount\":20}\n");
      String mapped = consume(broker, profile, "replica.source.orders", 2);
      assertContains(mapped, "trace:alpha", "order-1", "{\"amount\":10}",
          "trace:beta", "order-2", "{\"amount\":20}", "__replicator_id:");
      write(evidence, "data-mapping.log", mapped);

      String assignmentLogs = connect.getLogs();
      assertContains(assignmentLogs, "source.orders-0", "source.orders-1",
          "baseline-replicator-0", "baseline-replicator-1");
      write(evidence, "task-assignment.log", relevantLines(assignmentLogs,
          "Finished computing task topic partition assignments", "Successfully started up"));

      post(connect, "/connectors/baseline-replicator/restart?includeTasks=true&onlyFailed=false", "");
      awaitRunning(connect, 2);
      produceWithHeaders(broker, profile, "source.orders",
          "trace:gamma|order-3|{\"amount\":30}\n");
      String recoveredOffsets = consume(broker, profile, "replica.source.orders", 3);
      assertEquals(1, occurrences(recoveredOffsets, "order-1"));
      assertEquals(1, occurrences(recoveredOffsets, "order-2"));
      assertEquals(1, occurrences(recoveredOffsets, "order-3"));
      write(evidence, "offset-recovery.log", recoveredOffsets);

      produce(broker, profile, "source.ordered", "seq-1\nseq-2\nseq-3\nseq-4\nseq-5\n");
      String ordered = consume(broker, profile, "replica.source.ordered", 5);
      assertOrdered(ordered, "seq-1", "seq-2", "seq-3", "seq-4", "seq-5");
      write(evidence, "delivery-ordering.log", ordered);

      StringBuilder batch = new StringBuilder();
      for (int i = 1; i <= 20; i++) {
        batch.append("batch-").append(i).append('\n');
      }
      produce(broker, profile, "source.batch", batch.toString());
      String batched = consume(broker, profile, "replica.source.batch", 20);
      for (int i = 1; i <= 20; i++) {
        assertEquals(1, occurrences(batched, "batch-" + i + "\n"));
      }
      write(evidence, "batching.log", batched);

      restart(connect);
      await(Duration.ofSeconds(120), () -> httpReady(runningConnect));
      awaitRunning(connect, 2);
      produce(broker, profile, "source.ordered", "seq-6\n");
      String workerRecovered = consume(broker, profile, "replica.source.ordered", 6);
      assertOrdered(workerRecovered, "seq-1", "seq-2", "seq-3", "seq-4", "seq-5", "seq-6");
      write(evidence, "connect-worker-recovery.log", workerRecovered);

      restart(broker);
      await(Duration.ofSeconds(120), () -> execOk(runningBroker,
          kafkaTool(profile, "topics"), "--bootstrap-server", "broker:29092", "--list"));
      awaitRunning(connect, 2);
      produce(broker, profile, "source.ordered", "seq-7\n");
      String kafkaRecovered = consume(broker, profile, "replica.source.ordered", 7);
      assertOrdered(kafkaRecovered,
          "seq-1", "seq-2", "seq-3", "seq-4", "seq-5", "seq-6", "seq-7");
      write(evidence, "kafka-recovery.log", kafkaRecovered);

      String finalStatus = get(connect, "/connectors/baseline-replicator/status");
      assertContains(finalStatus, "\"state\":\"RUNNING\"", "\"id\":0", "\"id\":1");
      write(evidence, "final-status.json", finalStatus);
      write(evidence, "connect-worker.log", connect.getLogs());
      write(evidence, "kafka-broker.log", broker.getLogs());
    } finally {
      if (connect != null) {
        connect.stop();
      }
      if (broker != null) {
        broker.stop();
      }
      network.close();
      deleteTree(unpacked);
    }
  }

  private static GenericContainer<?> broker(String profile, Network network) {
    String image = profile.equals("original")
        ? "confluentinc/cp-kafka:7.9.6"
        : "apache/kafka:3.9.1";
    return new GenericContainer<>(DockerImageName.parse(image))
        .withNetwork(network)
        .withNetworkAliases("broker")
        .withEnv("KAFKA_NODE_ID", "1")
        .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
        .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@broker:29093")
        .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .withEnv("KAFKA_LISTENERS", "PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093")
        .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://broker:29092")
        .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT")
        .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
        .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .withEnv("CLUSTER_ID", "abcdefghijklmnopqrstuv")
        .waitingFor(Wait.forLogMessage(".*Kafka Server started.*\\n", 1))
        .withStartupTimeout(Duration.ofSeconds(120));
  }

  private static GenericContainer<?> connect(
      String profile, Network network, Path pluginRoot) throws IOException {
    if (profile.equals("original")) {
      return new GenericContainer<>(DockerImageName.parse("confluentinc/cp-kafka-connect:7.9.6"))
          .withNetwork(network)
          .withNetworkAliases("connect")
          .withExposedPorts(8083)
          .withFileSystemBind(pluginRoot.toString(), "/tmp/replicator", BindMode.READ_ONLY)
          .withEnv("CONNECT_BOOTSTRAP_SERVERS", "broker:29092")
          .withEnv("CONNECT_REST_PORT", "8083")
          .withEnv("CONNECT_GROUP_ID", "replicator-baseline-connect")
          .withEnv("CONNECT_CONFIG_STORAGE_TOPIC", "_baseline_connect_configs")
          .withEnv("CONNECT_OFFSET_STORAGE_TOPIC", "_baseline_connect_offsets")
          .withEnv("CONNECT_STATUS_STORAGE_TOPIC", "_baseline_connect_status")
          .withEnv("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1")
          .withEnv("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1")
          .withEnv("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1")
          .withEnv("CONNECT_KEY_CONVERTER", "org.apache.kafka.connect.storage.StringConverter")
          .withEnv("CONNECT_VALUE_CONVERTER", "org.apache.kafka.connect.converters.ByteArrayConverter")
          .withEnv("CONNECT_REST_ADVERTISED_HOST_NAME", "connect")
          .withEnv("CONNECT_PLUGIN_PATH", "/usr/share/java,/usr/share/confluent-hub-components,/tmp/replicator")
          .waitingFor(Wait.forHttp("/").forStatusCode(200))
          .withStartupTimeout(Duration.ofSeconds(180));
    }

    Path worker = pluginRoot.getParent().resolve("worker.properties");
    Files.writeString(worker, """
        bootstrap.servers=broker:29092
        group.id=replicator-baseline-connect
        key.converter=org.apache.kafka.connect.storage.StringConverter
        value.converter=org.apache.kafka.connect.converters.ByteArrayConverter
        config.storage.topic=_baseline_connect_configs
        offset.storage.topic=_baseline_connect_offsets
        status.storage.topic=_baseline_connect_status
        config.storage.replication.factor=1
        offset.storage.replication.factor=1
        status.storage.replication.factor=1
        listeners=http://0.0.0.0:8083
        rest.advertised.host.name=connect
        plugin.path=/opt/kafka/libs,/tmp/replicator
        """, StandardCharsets.UTF_8);
    return new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.1"))
        .withNetwork(network)
        .withNetworkAliases("connect")
        .withExposedPorts(8083)
        .withFileSystemBind(pluginRoot.toString(), "/tmp/replicator", BindMode.READ_ONLY)
        .withFileSystemBind(worker.toString(), "/tmp/worker.properties", BindMode.READ_ONLY)
        .withCommand("/opt/kafka/bin/connect-distributed.sh", "/tmp/worker.properties")
        .waitingFor(Wait.forHttp("/").forStatusCode(200))
        .withStartupTimeout(Duration.ofSeconds(180));
  }

  private static String connectorRequest() {
    return """
        {"name":"baseline-replicator","config":{
          "connector.class":"io.confluent.connect.replicator.ReplicatorSourceConnector",
          "tasks.max":"2",
          "src.kafka.bootstrap.servers":"broker:29092",
          "dest.kafka.bootstrap.servers":"broker:29092",
          "topic.whitelist":"source.orders,source.ordered,source.batch",
          "topic.rename.format":"replica.${topic}",
          "topic.auto.create":"true",
          "topic.preserve.partitions":"true",
          "topic.config.sync":"false",
          "topic.poll.interval.ms":"1000",
          "consumer.poll.timeout.interval.ms":"1000",
          "topic.create.backoff.ms":"1000",
          "dest.topic.replication.factor":"1",
          "confluent.topic.replication.factor":"1",
          "offset.topic.commit":"false",
          "offset.timestamps.commit":"false",
          "provenance.header.enable":"true",
          "src.key.converter":"io.confluent.connect.replicator.util.ByteArrayConverter",
          "src.value.converter":"io.confluent.connect.replicator.util.ByteArrayConverter",
          "src.header.converter":"io.confluent.connect.replicator.util.ByteArrayConverter",
          "key.converter":"io.confluent.connect.replicator.util.ByteArrayConverter",
          "value.converter":"io.confluent.connect.replicator.util.ByteArrayConverter",
          "header.converter":"io.confluent.connect.replicator.util.ByteArrayConverter"
        }}
        """;
  }

  private static void createTopic(
      GenericContainer<?> broker, String profile, String topic, int partitions) throws Exception {
    Container.ExecResult result = broker.execInContainer(kafkaTool(profile, "topics"),
        "--bootstrap-server", "broker:29092", "--create", "--if-not-exists",
        "--topic", topic, "--partitions", Integer.toString(partitions),
        "--replication-factor", "1");
    assertEquals(0, result.getExitCode(), result.getStderr());
  }

  private static void produce(
      GenericContainer<?> broker, String profile, String topic, String records) throws Exception {
    String command = "printf '%s' " + shellQuote(records) + " | " + kafkaTool(profile, "console-producer")
        + " --bootstrap-server broker:29092 --topic " + topic + " --sync";
    Container.ExecResult result = broker.execInContainer("bash", "-lc", command);
    assertEquals(0, result.getExitCode(), result.getStderr());
  }

  private static void produceWithHeaders(
      GenericContainer<?> broker, String profile, String topic, String records) throws Exception {
    String command = "printf '%s' " + shellQuote(records) + " | " + kafkaTool(profile, "console-producer")
        + " --bootstrap-server broker:29092 --topic " + topic
        + " --property parse.headers=true --property parse.key=true"
        + " --property headers.delimiter='|' --property headers.separator=','"
        + " --property headers.key.separator=: --property key.separator='|' --sync";
    Container.ExecResult result = broker.execInContainer("bash", "-lc", command);
    assertEquals(0, result.getExitCode(), result.getStderr());
  }

  private static String consume(
      GenericContainer<?> broker, String profile, String topic, int count) throws Exception {
    Container.ExecResult result = broker.execInContainer(kafkaTool(profile, "console-consumer"),
        "--bootstrap-server", "broker:29092", "--topic", topic, "--from-beginning",
        "--max-messages", Integer.toString(count), "--timeout-ms", "30000",
        "--property", "print.key=true", "--property", "print.headers=true",
        "--property", "print.timestamp=true");
    assertEquals(0, result.getExitCode(), result.getStderr());
    return result.getStdout();
  }

  private static String kafkaTool(String profile, String tool) {
    return profile.equals("original") ? "kafka-" + tool : "/opt/kafka/bin/kafka-" + tool + ".sh";
  }

  private static void awaitRunning(GenericContainer<?> connect, int tasks) throws Exception {
    await(Duration.ofSeconds(120), () -> {
      try {
        String status = get(connect, "/connectors/baseline-replicator/status");
        return status.contains("\"connector\":{\"state\":\"RUNNING\"")
            && occurrences(status, "\"state\":\"RUNNING\"") >= tasks + 1;
      } catch (Throwable ignored) {
        return false;
      }
    });
  }

  private static boolean httpReady(GenericContainer<?> connect) {
    try {
      Container.ExecResult result = connect.execInContainer(
          "bash", "-lc", "curl -fsS http://localhost:8083/ >/dev/null");
      return result.getExitCode() == 0;
    } catch (Exception ignored) {
      return false;
    }
  }

  private static String get(GenericContainer<?> connect, String path) throws Exception {
    return request(connect, path, "GET", null);
  }

  private static String post(GenericContainer<?> connect, String path, String body) throws Exception {
    return request(connect, path, "POST", body);
  }

  private static void post(GenericContainer<?> connect, String path) throws Exception {
    post(connect, path, "");
  }

  private static String request(
      GenericContainer<?> connect, String path, String method, String body) throws Exception {
    URI uri = URI.create("http://" + connect.getHost() + ":" + connect.getMappedPort(8083) + path);
    HttpRequest.Builder builder = HttpRequest.newBuilder(uri).timeout(HTTP_TIMEOUT);
    if (body == null) {
      builder.GET();
    } else {
      builder.header("Content-Type", "application/json")
          .method(method, HttpRequest.BodyPublishers.ofString(body));
    }
    HttpResponse<String> response = HttpClient.newHttpClient().send(
        builder.build(), HttpResponse.BodyHandlers.ofString());
    assertTrue(response.statusCode() >= 200 && response.statusCode() < 300,
        method + " " + path + " returned " + response.statusCode() + ": " + response.body());
    return response.body();
  }

  private static void restart(GenericContainer<?> container) {
    DockerClient client = DockerClientFactory.instance().client();
    client.restartContainerCmd(container.getContainerId()).withTimeout(20).exec();
  }

  private static Path unpackPlugin(Path zip, Path destination) throws IOException {
    try (ZipInputStream input = new ZipInputStream(Files.newInputStream(zip))) {
      ZipEntry entry;
      while ((entry = input.getNextEntry()) != null) {
        Path target = destination.resolve(entry.getName()).normalize();
        if (!target.startsWith(destination)) {
          throw new IOException("ZIP entry escapes destination: " + entry.getName());
        }
        if (entry.isDirectory()) {
          Files.createDirectories(target);
        } else {
          Files.createDirectories(target.getParent());
          Files.copy(input, target);
        }
      }
    }
    try (var children = Files.list(destination)) {
      return children.filter(Files::isDirectory)
          .filter(path -> Files.isDirectory(path.resolve("lib")))
          .findFirst()
          .orElseThrow(() -> new IOException("Plugin ZIP has no root directory containing lib/"));
    }
  }

  private static Path requiredAbsolutePath(String property) {
    String value = System.getProperty(property);
    assertTrue(value != null && !value.isBlank(), "Missing -D" + property);
    Path path = Path.of(value).toAbsolutePath().normalize();
    assertTrue(path.isAbsolute() && Files.isRegularFile(path), property + " must be an absolute file");
    return path;
  }

  private static Path evidenceDirectory() throws IOException {
    String value = System.getProperty("connector.evidence.dir");
    Path path = value == null || value.isBlank()
        ? Files.createTempDirectory("replicator-evidence-")
        : Path.of(value).toAbsolutePath().normalize();
    Files.createDirectories(path);
    return path;
  }

  private static void write(Path root, String name, String content) throws IOException {
    Files.writeString(root.resolve(name), content + System.lineSeparator(), StandardCharsets.UTF_8);
  }

  private static boolean execOk(GenericContainer<?> container, String... command) {
    try {
      return container.execInContainer(command).getExitCode() == 0;
    } catch (Exception ignored) {
      return false;
    }
  }

  private static void await(Duration timeout, BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(1000);
    }
    throw new AssertionError("Condition did not become true within " + timeout);
  }

  private static void assertContains(String actual, String... expected) {
    for (String value : expected) {
      assertTrue(actual.contains(value), "Missing '" + value + "' in:\n" + actual);
    }
  }

  private static void assertOrdered(String actual, String... values) {
    int previous = -1;
    for (String value : values) {
      int current = actual.indexOf(value);
      assertTrue(current > previous, "Expected ordered value " + value + " in:\n" + actual);
      previous = current;
    }
  }

  private static int occurrences(String value, String token) {
    int count = 0;
    int offset = 0;
    while ((offset = value.indexOf(token, offset)) >= 0) {
      count++;
      offset += token.length();
    }
    return count;
  }

  private static String relevantLines(String log, String... needles) {
    StringBuilder result = new StringBuilder();
    for (String line : log.split("\\R")) {
      for (String needle : needles) {
        if (line.contains(needle)) {
          result.append(line).append(System.lineSeparator());
          break;
        }
      }
    }
    return result.toString();
  }

  private static String shellQuote(String value) {
    return "'" + value.replace("'", "'\\''") + "'";
  }

  private static void deleteTree(Path root) throws IOException {
    if (!Files.exists(root)) {
      return;
    }
    try (var paths = Files.walk(root)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(path);
      }
    }
  }
}
