package io.automq.connect.jdbc.e2e;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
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
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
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
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Full rewritten-runtime behavior checks for the JDBC source and sink connector. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class JdbcConnectorE2ETest {
  private static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
  private static final String CONNECTOR_VERSION = "10.9.9";
  private static final String SOURCE_CLASS = "io.automq.connect.jdbc.JdbcSourceConnector";
  private static final String SINK_CLASS = "io.automq.connect.jdbc.JdbcSinkConnector";
  private static final String DB_CONTAINER_PATH = "jdbc:sqlite:/data/jdbc-e2e.db";
  private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(8);
  private static final Duration SCENARIO_TIMEOUT = Duration.ofSeconds(100);

  private final HttpClient http = newHttpClient();
  private final List<String> cleanupEvents = new ArrayList<>();
  private Network network;
  private KafkaContainer kafka;
  private GenericContainer<?> connect;
  private Path extractionRoot;
  private Path databaseRoot;
  private Path databaseFile;
  private Path evidenceRoot;
  private String connectBaseUrl;
  private String lastRestFailure;

  @BeforeAll
  void startEnvironment() throws Exception {
    assumeTrue(
        Boolean.parseBoolean(System.getProperty("connector.integration", "true")),
        "Set -Dconnector.integration=true to execute Testcontainers scenarios");
    String profile = requiredProperty("connector.runtime.profile");
    assertEquals("rewritten", profile, "The migrated suite only supports the rewritten runtime");
    Path pluginZip = Path.of(requiredProperty("connector.plugin.zip")).toAbsolutePath().normalize();
    assertTrue(Files.isRegularFile(pluginZip), "connector.plugin.zip must identify a readable ZIP");

    evidenceRoot = evidenceRoot();
    extractionRoot = Files.createTempDirectory("jdbc-e2e-plugin-");
    Path pluginRoot = extractPlugin(pluginZip, extractionRoot);
    databaseRoot = Files.createTempDirectory("jdbc-e2e-database-");
    databaseFile = databaseRoot.resolve("jdbc-e2e.db");
    initializeSourceTable(true);

    network = Network.newNetwork();
    kafka =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");
    kafka.start();
    connect = createConnectContainer(pluginRoot);
    Files.deleteIfExists(evidenceRoot.resolve("environment/connect-worker.log"));
    connect.start();
    connectBaseUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);

    JsonNode discovery = awaitValue("JDBC connector discovery", () -> getJsonQuietly("/connector-plugins"),
        value -> value != null && containsConnector(value, SOURCE_CLASS) && containsConnector(value, SINK_CLASS));
    writeJson(evidenceRoot.resolve("environment/plugin-discovery.json"), discovery);
    JsonNode version = getJson("/");
    assertEquals("3.9.1", version.path("version").asText(), "Unexpected Kafka Connect version");
    writeEnvironmentEvidence(profile, pluginZip, version);
  }

  @AfterAll
  void stopEnvironment() throws Exception {
    if (connect == null && kafka == null && network == null) {
      return;
    }
    List<Throwable> failures = new ArrayList<>();
    stopContainer("connect", connect, failures);
    stopContainer("kafka", kafka, failures);
    if (network != null) {
      try {
        network.close();
        cleanupEvents.add("network: stopped and removed");
      } catch (Throwable failure) {
        failures.add(failure);
      }
    }
    if (extractionRoot != null) {
      try {
        deleteRecursively(extractionRoot);
        cleanupEvents.add("temporary plugin extraction: removed");
      } catch (Throwable failure) {
        failures.add(failure);
      }
    }
    if (databaseRoot != null) {
      try {
        deleteRecursively(databaseRoot);
        cleanupEvents.add("temporary SQLite database: removed");
      } catch (Throwable failure) {
        failures.add(failure);
      }
    }
    if (evidenceRoot != null) {
      writeJson(
          evidenceRoot.resolve("environment/cleanup.json"),
          Map.of("completed_at", Instant.now().toString(), "events", cleanupEvents,
              "failure_count", failures.size()));
    }
    if (!failures.isEmpty()) {
      Exception cleanupFailure = new Exception("One or more E2E cleanup operations failed");
      failures.forEach(cleanupFailure::addSuppressed);
      throw cleanupFailure;
    }
  }

  @Test
  @Order(1)
  void sourceBasicRecord() throws Exception {
    String id = "source-basic-record";
    runScenario(id, () -> {
      initializeSourceTable(true);
      try (Connection connection = databaseConnection(); Statement statement = connection.createStatement()) {
        statement.executeUpdate("DELETE FROM source_items WHERE id=3");
      }
      String topic = sourceTopic(id);
      createTopic(topic, 1);
      String connector = id + "-source";
      startConnector(connector, sourceConfig(id + "-"), 1);
      List<JsonNode> records = consumeJson(topic, id + "-group", 2);
      assertEquals(List.of(1, 2), payloadIds(records));
      assertEquals("one", records.get(0).path("payload").path("name").asText());
      writeResult(id, Map.of("topic", topic, "records", records, "ids", payloadIds(records)));
    }, id + "-source");
  }

  @Test
  @Order(2)
  void sinkAutoCreate() throws Exception {
    String id = "sink-auto-create";
    runScenario(id, () -> {
      dropTable("sink_auto_create");
      String topic = id;
      createTopic(topic, 1);
      String connector = id + "-sink";
      startConnector(connector, sinkConfig(topic, "sink_auto_create", 2, false), 1);
      produceJson(topic, List.of(
          "{\"id\":1,\"name\":\"alpha\",\"amount\":1.25,\"active\":true,\"note\":null}",
          "{\"id\":2,\"name\":\"beta\",\"amount\":2.5,\"active\":false,\"note\":\"note\"}"));
      awaitValue("sink rows", () -> tableCount("sink_auto_create"), count -> count == 2);
      List<String> columns = tableColumns("sink_auto_create");
      assertTrue(columns.containsAll(List.of("id", "name", "amount", "active", "note")));
      writeResult(id, Map.of("table", "sink_auto_create", "columns", columns,
          "row_count", tableCount("sink_auto_create"), "status", getJson("/connectors/" + connector + "/status")));
    }, id + "-sink");
  }

  @Test
  @Order(3)
  void taskAssignment() throws Exception {
    String id = "task-assignment";
    String source = id + "-source";
    String sink = id + "-sink";
    runScenario(id, () -> {
      initializeSourceTable(true);
      String topic = sourceTopic(id);
      createTopic(topic, 1);
      startConnector(source, sourceConfig(id + "-"), 1);
      startConnector(sink, sinkConfig(topic, "task_assignment_sink", 2, true), 1);
      JsonNode discovery = getJson("/connector-plugins");
      JsonNode sourceStatus = getJson("/connectors/" + source + "/status");
      JsonNode sinkStatus = getJson("/connectors/" + sink + "/status");
      assertTrue(containsConnector(discovery, SOURCE_CLASS));
      assertTrue(containsConnector(discovery, SINK_CLASS));
      assertRunning(sourceStatus, 1);
      assertRunning(sinkStatus, 1);
      writeResult(id, Map.of("plugin_discovery", discovery, "source_status", sourceStatus,
          "sink_status", sinkStatus));
    }, source, sink);
  }

  @Test
  @Order(4)
  void offsetRecovery() throws Exception {
    String id = "offset-recovery";
    String connector = id + "-source";
    runScenario(id, () -> {
      initializeSourceTable(true);
      String topic = sourceTopic(id);
      createTopic(topic, 1);
      startConnector(connector, sourceConfig(id + "-"), 1);
      String group = id + "-group";
      List<JsonNode> before = consumeJson(topic, group, 3);
      assertEquals(List.of(1, 2, 3), payloadIds(before));
      Thread.sleep(2000);
      post("/connectors/" + connector + "/tasks/0/restart", Map.of());
      awaitRunning(connector, 1);
      insertSourceRow(4, "four", 4.0, 1, "after-restart", null);
      List<JsonNode> after = consumeJson(topic, group, 1);
      assertEquals(List.of(4), payloadIds(after), "restart must resume the committed source offset");
      writeResult(id, Map.of("before_restart", before, "after_restart", after,
          "restart_status", getJson("/connectors/" + connector + "/status")));
    }, connector);
  }

  @Test
  @Order(5)
  void batchingBackpressure() throws Exception {
    String id = "batching-backpressure";
    String connector = id + "-sink";
    runScenario(id, () -> {
      dropTable("batching_backpressure_sink");
      createTopic(id, 1);
      startConnector(connector, sinkConfig(id, "batching_backpressure_sink", 2, false), 1);
      List<String> values = new ArrayList<>();
      for (int i = 1; i <= 5; i++) {
        values.add("{\"id\":" + i + ",\"name\":\"row-" + i + "\"}");
      }
      produceJson(id, values);
      awaitValue("all batched sink rows", () -> tableCount("batching_backpressure_sink"), count -> count == 5);
      JsonNode status = awaitRunning(connector, 1);
      assertEquals(5, tableCount("batching_backpressure_sink"));
      writeResult(id, Map.of("batch_size", 2, "row_count", tableCount("batching_backpressure_sink"),
          "status", status));
    }, connector);
  }

  @Test
  @Order(6)
  void schemaEvolution() throws Exception {
    String id = "schema-evolution";
    String source = id + "-source";
    String sink = id + "-sink";
    runScenario(id, () -> {
      initializeSourceTable(false);
      dropTable("schema_evolution_sink");
      String topic = sourceTopic(id);
      createTopic(topic, 1);
      startConnector(source, sourceConfig(id + "-"), 1);
      startConnector(sink, sinkConfig(topic, "schema_evolution_sink", 2, true), 1);
      awaitValue("initial evolved sink row", () -> tableCount("schema_evolution_sink"), count -> count >= 2);
      try (Connection connection = databaseConnection(); Statement statement = connection.createStatement()) {
        statement.executeUpdate("ALTER TABLE source_items ADD COLUMN category TEXT");
      }
      insertSourceRow(4, "four", 4.0, 1, "evolved", "new");
      awaitValue("evolved category column", () -> tableColumns("schema_evolution_sink"),
          columns -> columns.contains("category"));
      awaitValue("evolved sink value", () -> queryString("schema_evolution_sink", "category", 4),
          value -> "new".equals(value));
      writeResult(id, Map.of("columns", tableColumns("schema_evolution_sink"),
          "category_value", queryString("schema_evolution_sink", "category", 4),
          "row_count", tableCount("schema_evolution_sink")));
    }, source, sink);
  }

  @Test
  @Order(7)
  void observabilityOperations() throws Exception {
    String id = "observability-operations";
    String connector = id + "-sink";
    runScenario(id, () -> {
      dropTable("observability_sink");
      createTopic(id, 1);
      startConnector(connector, sinkConfig(id, "observability_sink", 1, false), 1);
      JsonNode version = getJson("/");
      JsonNode discovery = getJson("/connector-plugins");
      JsonNode status = awaitRunning(connector, 1);
      assertEquals("3.9.1", version.path("version").asText());
      assertTrue(containsConnector(discovery, SOURCE_CLASS));
      assertTrue(containsConnector(discovery, SINK_CLASS));
      produceJson(id, List.of("{\"id\":1,\"name\":\"observable\"}"));
      awaitValue("observable sink row", () -> tableCount("observability_sink"), count -> count == 1);
      String logs = connect.getLogs();
      assertFalse(logs.isBlank(), "Connect worker log must be available for operations");
      writeResult(id, Map.of("connect_version", version, "plugin_discovery", discovery,
          "status", status, "worker_log_present", true));
    }, connector);
  }

  @Test
  @Order(8)
  void connectWorkerRecovery() throws Exception {
    String id = "connect-worker-recovery";
    String connector = id + "-source";
    runScenario(id, () -> {
      initializeSourceTable(true);
      // Keep the recovery baseline deterministic: this scenario starts with exactly
      // two source rows and adds id=4 only after the worker restart.
      try (Connection connection = databaseConnection(); Statement statement = connection.createStatement()) {
        statement.executeUpdate("DELETE FROM source_items WHERE id=3");
      }
      String topic = sourceTopic(id);
      createTopic(topic, 1);
      startConnector(connector, sourceConfig(id + "-"), 1);
      String group = id + "-group";
      List<JsonNode> before = consumeJson(topic, group, 2);
      assertEquals(List.of(1, 2), payloadIds(before));
      Thread.sleep(2000);
      Instant faultStarted = Instant.now();
      DockerClientFactory.instance().client().restartContainerCmd(connect.getContainerId()).exec();
      refreshConnectBaseUrl();
      JsonNode status = awaitRunning(connector, 1);
      insertSourceRow(4, "four", 4.0, 1, "after-worker-restart", null);
      List<JsonNode> after = consumeJson(topic, group, 1);
      assertEquals(List.of(4), payloadIds(after));
      writeResult(id, Map.of("before_restart", before, "after_restart", after,
          "status", status, "fault_started_at", faultStarted.toString(),
          "fault_ended_at", Instant.now().toString()));
    }, connector);
  }

  @Test
  @Order(9)
  void kafkaRecovery() throws Exception {
    String id = "kafka-recovery";
    String connector = id + "-sink";
    runScenario(id, () -> {
      dropTable("kafka_recovery_sink");
      createTopic(id, 1);
      startConnector(connector, sinkConfig(id, "kafka_recovery_sink", 1, false), 1);
      Instant faultStarted = Instant.now();
      pauseContainer(kafka);
      try {
        Thread.sleep(2500);
      } finally {
        unpauseContainer(kafka);
      }
      produceJson(id, List.of("{\"id\":5,\"name\":\"recovered\"}"));
      awaitValue("sink row after Kafka recovery", () -> tableCount("kafka_recovery_sink"), count -> count == 1);
      JsonNode status = awaitRunning(connector, 1);
      assertEquals("RUNNING", status.path("connector").path("state").asText());
      writeResult(id, Map.of("row_count", tableCount("kafka_recovery_sink"), "status", status,
          "fault_started_at", faultStarted.toString(), "fault_ended_at", Instant.now().toString()));
    }, connector);
  }

  private void runScenario(String id, CheckedRunnable body, String... connectorNames) throws Exception {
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
      String[] names = connectorNames.length == 0 ? new String[] {id} : connectorNames;
      for (String name : names) {
        try {
          deleteConnector(name);
        } catch (Exception cleanupFailure) {
          writeText(scenarioPath(id, "cleanup-failure-" + name + ".txt"), stack(cleanupFailure));
        }
      }
      writeJson(scenarioPath(id, "timeline.json"),
          Map.of("started_at", started.toString(), "ended_at", Instant.now().toString()));
    }
  }

  private JsonNode startConnector(String name, Map<String, String> config, int expectedTasks)
      throws Exception {
    String response = post("/connectors", Map.of("name", name, "config", config));
    writeJson(scenarioPath(name, "connector-create.json"), JSON.readTree(redact(response)));
    return awaitRunning(name, expectedTasks);
  }

  private JsonNode awaitRunning(String name, int expectedTasks) throws Exception {
    JsonNode status = awaitValue(name + " RUNNING", () -> getJsonQuietly("/connectors/" + name + "/status"), value -> {
      if (value == null || !"RUNNING".equals(value.path("connector").path("state").asText())
          || value.path("tasks").size() != expectedTasks) return false;
      for (JsonNode task : value.path("tasks")) {
        if (!"RUNNING".equals(task.path("state").asText())) return false;
      }
      return true;
    });
    writeJson(scenarioPath(name, "connect-status.json"), status);
    return status;
  }

  private Map<String, String> sourceConfig(String prefix) {
    Map<String, String> config = new LinkedHashMap<>();
    config.put("connector.class", SOURCE_CLASS);
    config.put("tasks.max", "1");
    config.put("connection.url", DB_CONTAINER_PATH);
    config.put("mode", "incrementing");
    config.put("incrementing.column.name", "id");
    // Keep the legacy table whitelist together with incrementing.column.name; the
    // connector rejects mixing that pair with the newer mapping configuration.
    config.put("table.whitelist", "source_items");
    config.put("topic.prefix", prefix);
    config.put("poll.interval.ms", "500");
    config.put("batch.max.rows", "100");
    config.put("key.converter", "org.apache.kafka.connect.storage.StringConverter");
    config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
    config.put("value.converter.schemas.enable", "true");
    config.put("errors.log.enable", "true");
    config.put("errors.log.include.messages", "false");
    return config;
  }

  private Map<String, String> sinkConfig(String topic, String table, int batchSize, boolean schemas) {
    Map<String, String> config = new LinkedHashMap<>();
    config.put("connector.class", SINK_CLASS);
    config.put("tasks.max", "1");
    config.put("topics", topic);
    config.put("connection.url", DB_CONTAINER_PATH);
    config.put("table.name.format", table);
    config.put("auto.create", "true");
    config.put("auto.evolve", "true");
    config.put("insert.mode", "insert");
    config.put("pk.mode", "none");
    config.put("batch.size", Integer.toString(batchSize));
    config.put("max.retries", "5");
    config.put("retry.backoff.ms", "500");
    config.put("key.converter", "org.apache.kafka.connect.storage.StringConverter");
    config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
    // JdbcSinkConnector requires a non-null Connect schema for record values when pk.mode=none.
    // Direct sink fixtures are wrapped by produceJson; source-to-sink scenarios already carry one.
    config.put("value.converter.schemas.enable", "true");
    config.put("errors.log.enable", "true");
    config.put("errors.log.include.messages", "false");
    return config;
  }

  private void createTopic(String topic, int partitions) throws Exception {
    Properties properties = new Properties();
    properties.put("bootstrap.servers", kafka.getBootstrapServers());
    try (AdminClient admin = AdminClient.create(properties)) {
      try {
        admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get(30, TimeUnit.SECONDS);
      } catch (Exception failure) {
        if (!failure.toString().contains("TopicExistsException")) throw failure;
      }
    }
  }

  private void produceJson(String topic, List<String> values) throws Exception {
    Properties properties = new Properties();
    properties.put("bootstrap.servers", kafka.getBootstrapServers());
    properties.put("key.serializer", StringSerializer.class.getName());
    properties.put("value.serializer", StringSerializer.class.getName());
    properties.put("acks", "all");
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
      for (int i = 0; i < values.size(); i++) {
        JsonNode value = JSON.readTree(values.get(i));
        if (!value.has("schema")) value = withInferredSchema(value);
        producer.send(new ProducerRecord<>(topic, "key-" + i, value.toString())).get(30, TimeUnit.SECONDS);
      }
      producer.flush();
    }
  }

  private JsonNode withInferredSchema(JsonNode payload) {
    var fields = JSON.createArrayNode();
    payload.fieldNames().forEachRemaining(field -> {
      JsonNode value = payload.path(field);
      String type = value.isIntegralNumber() ? "int32"
          : value.isFloatingPointNumber() ? "double"
          : value.isBoolean() ? "boolean" : "string";
      fields.add(JSON.createObjectNode().put("field", field).put("type", type).put("optional", true));
    });
    var schema = JSON.createObjectNode();
    schema.put("type", "struct");
    schema.set("fields", fields);
    schema.put("optional", false);
    schema.put("name", "jdbc_e2e_record");
    var record = JSON.createObjectNode();
    record.set("schema", schema);
    record.set("payload", payload);
    return record;
  }

  private List<JsonNode> consumeJson(String topic, String group, int expected) throws Exception {
    Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, group);
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
    properties.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "500");
    List<JsonNode> records = new ArrayList<>();
    Instant deadline = Instant.now().plus(SCENARIO_TIMEOUT);
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
      consumer.subscribe(List.of(topic));
      while (Instant.now().isBefore(deadline) && records.size() < expected) {
        for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
          records.add(JSON.readTree(record.value()));
        }
      }
      consumer.commitSync();
    }
    assertEquals(expected, records.size(), "timed out consuming " + expected + " records from " + topic);
    return records;
  }

  private List<Integer> payloadIds(List<JsonNode> records) {
    List<Integer> ids = new ArrayList<>();
    for (JsonNode record : records) {
      JsonNode payload = record.has("payload") ? record.path("payload") : record;
      ids.add(payload.path("id").asInt());
    }
    return ids;
  }

  private String sourceTopic(String id) {
    return id + "-source_items";
  }

  private void initializeSourceTable(boolean withCategory) throws SQLException {
    try (Connection connection = databaseConnection(); Statement statement = connection.createStatement()) {
      statement.executeUpdate("DROP TABLE IF EXISTS source_items");
      statement.executeUpdate(withCategory
          ? "CREATE TABLE source_items (id INTEGER PRIMARY KEY, name TEXT, amount REAL, active INTEGER, note TEXT, category TEXT)"
          : "CREATE TABLE source_items (id INTEGER PRIMARY KEY, name TEXT, amount REAL, active INTEGER, note TEXT)");
      statement.executeUpdate("INSERT INTO source_items(id,name,amount,active,note" + (withCategory ? ",category" : "")
          + ") VALUES (1,'one',1.0,1,NULL" + (withCategory ? ",'base'" : "") + ")");
      statement.executeUpdate("INSERT INTO source_items(id,name,amount,active,note" + (withCategory ? ",category" : "")
          + ") VALUES (2,'two',2.0,1,NULL" + (withCategory ? ",'base'" : "") + ")");
      statement.executeUpdate("INSERT INTO source_items(id,name,amount,active,note" + (withCategory ? ",category" : "")
          + ") VALUES (3,'three',3.0,1,NULL" + (withCategory ? ",'base'" : "") + ")");
    }
  }

  private void insertSourceRow(int id, String name, double amount, int active, String note, String category)
      throws SQLException {
    try (Connection connection = databaseConnection(); var prepared = connection.prepareStatement(
        "INSERT INTO source_items(id,name,amount,active,note,category) VALUES (?,?,?,?,?,?)")) {
      prepared.setInt(1, id);
      prepared.setString(2, name);
      prepared.setDouble(3, amount);
      prepared.setInt(4, active);
      prepared.setString(5, note);
      if (category == null) prepared.setNull(6, java.sql.Types.VARCHAR); else prepared.setString(6, category);
      prepared.executeUpdate();
    }
  }

  private Connection databaseConnection() throws SQLException {
    return DriverManager.getConnection("jdbc:sqlite:" + databaseFile);
  }

  private void dropTable(String table) throws SQLException {
    if (!table.matches("[A-Za-z0-9_]+")) throw new IllegalArgumentException("unsafe table name");
    try (Connection connection = databaseConnection(); Statement statement = connection.createStatement()) {
      statement.executeUpdate("DROP TABLE IF EXISTS \"" + table + "\"");
    }
  }

  private int tableCount(String table) {
    try (Connection connection = databaseConnection(); Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT COUNT(*) FROM \"" + table + "\"")) {
      return result.next() ? result.getInt(1) : 0;
    } catch (SQLException failure) {
      return 0;
    }
  }

  private List<String> tableColumns(String table) {
    List<String> columns = new ArrayList<>();
    try (Connection connection = databaseConnection(); Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("PRAGMA table_info(\"" + table + "\")")) {
      while (result.next()) columns.add(result.getString("name"));
    } catch (SQLException ignored) {
      // The table may not exist yet while a connector is creating it.
    }
    return columns;
  }

  private String queryString(String table, String column, int id) {
    try (Connection connection = databaseConnection(); Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT \"" + column + "\" FROM \"" + table + "\" WHERE id=" + id)) {
      return result.next() ? result.getString(1) : null;
    } catch (SQLException failure) {
      return null;
    }
  }

  private GenericContainer<?> createConnectContainer(Path pluginRoot) throws IOException {
    String properties = String.join("\n",
        "bootstrap.servers=kafka:19092",
        "group.id=jdbc-e2e-connect",
        "key.converter=org.apache.kafka.connect.storage.StringConverter",
        "value.converter=org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable=true",
        "config.storage.topic=jdbc-e2e-configs",
        "offset.storage.topic=jdbc-e2e-offsets",
        "status.storage.topic=jdbc-e2e-status",
        "config.storage.replication.factor=1",
        "offset.storage.replication.factor=1",
        "status.storage.replication.factor=1",
        "config.storage.partitions=1",
        "offset.storage.partitions=1",
        "status.storage.partitions=1",
        "listeners=http://0.0.0.0:8083",
        "rest.advertised.host.name=connect",
        "plugin.path=/opt/connectors",
        "offset.flush.interval.ms=1000",
        "offset.flush.timeout.ms=10000",
        "",
        "");
    return new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.1"))
        .withNetwork(network)
        .withNetworkAliases("connect")
        .withExposedPorts(8083)
        .withCopyFileToContainer(MountableFile.forHostPath(pluginRoot), "/opt/connectors/jdbc")
        .withFileSystemBind(databaseRoot.toString(), "/data", BindMode.READ_WRITE)
        .withCopyToContainer(Transferable.of(properties.getBytes(UTF_8), 0644),
            "/opt/evaluate/connect-distributed.properties")
        .withCommand("/bin/bash", "-c", "/opt/kafka/bin/connect-distributed.sh /opt/evaluate/connect-distributed.properties")
        .withLogConsumer(this::appendConnectLog)
        .withStartupAttempts(1)
        .waitingFor(Wait.forHttp("/connector-plugins").forStatusCode(200).withStartupTimeout(STARTUP_TIMEOUT));
  }

  private String get(String path) throws Exception {
    return send(HttpRequest.newBuilder(URI.create(connectBaseUrl + path)).timeout(Duration.ofSeconds(30)).GET().build());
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
    return send(HttpRequest.newBuilder(URI.create(connectBaseUrl + path))
        .timeout(Duration.ofSeconds(30)).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))).build());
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
    HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(connectBaseUrl + "/connectors/" + name))
        .timeout(Duration.ofSeconds(30)).DELETE().build(), HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 404 && (response.statusCode() < 200 || response.statusCode() >= 300)) {
      throw new IOException("DELETE connector returned " + response.statusCode() + ": " + redact(response.body()));
    }
  }

  private void refreshConnectBaseUrl() {
    var inspected = DockerClientFactory.instance().client().inspectContainerCmd(connect.getContainerId()).exec();
    var bindings = inspected.getNetworkSettings().getPorts().getBindings().get(ExposedPort.tcp(8083));
    if (bindings == null || bindings.length == 0) throw new IllegalStateException("Connect REST port is not mapped");
    connectBaseUrl = "http://127.0.0.1:" + bindings[0].getHostPortSpec();
  }

  private void pauseContainer(GenericContainer<?> container) {
    DockerClientFactory.instance().client().pauseContainerCmd(container.getContainerId()).exec();
  }

  private void unpauseContainer(GenericContainer<?> container) {
    DockerClientFactory.instance().client().unpauseContainerCmd(container.getContainerId()).exec();
  }

  private void stopContainer(String name, GenericContainer<?> container, List<Throwable> failures) {
    if (container == null) return;
    try {
      if (evidenceRoot != null && name.equals("connect")) {
        writeText(evidenceRoot.resolve("environment/connect-worker.log"), redact(container.getLogs()));
      }
      container.stop();
      cleanupEvents.add(name + ": stopped and removed");
    } catch (Throwable failure) {
      failures.add(failure);
    }
  }

  private void writeEnvironmentEvidence(String profile, Path pluginZip, JsonNode version) throws Exception {
    writeJson(evidenceRoot.resolve("environment/runtime.json"), Map.of(
        "schema_version", 1, "profile", profile, "connect_distribution", "apache",
        "kafka_version", "3.9.1", "kafka_connect_version", "3.9.1",
        "kafka_container", kafka.getContainerId(), "connect_container", connect.getContainerId(),
        "network", network.getId(), "plugin_zip_sha256", sha256(pluginZip)));
    writeJson(evidenceRoot.resolve("environment/connect-version.json"), version);
  }

  private synchronized void appendConnectLog(OutputFrame frame) {
    if (evidenceRoot == null || frame == null) return;
    try {
      Files.writeString(evidenceRoot.resolve("environment/connect-worker.log"), redact(frame.getUtf8String()), UTF_8,
          StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    } catch (IOException failure) {
      failure.printStackTrace(System.err);
    }
  }

  private void writeResult(String scenarioId, Map<String, ?> observations) throws IOException {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("scenario_id", scenarioId);
    result.put("observed_at", Instant.now().toString());
    result.putAll(observations);
    writeJson(scenarioPath(scenarioId, "result.json"), result);
  }

  private Path scenarioPath(String scenarioId, String fileName) {
    return evidenceRoot.resolve("scenarios").resolve(scenarioId).resolve(fileName);
  }

  private Path evidenceRoot() throws IOException {
    String configured = System.getProperty("connector.evidence.dir", "").trim();
    Path root = configured.isEmpty() ? Path.of("target", "jdbc-e2e-evidence").toAbsolutePath()
        : Path.of(configured).toAbsolutePath().normalize();
    Files.createDirectories(root.resolve("environment"));
    Files.createDirectories(root.resolve("scenarios"));
    return root;
  }

  private static boolean containsConnector(JsonNode discovery, String className) {
    if (discovery == null || !discovery.isArray()) return false;
    for (JsonNode item : discovery) if (className.equals(item.path("class").asText())) return true;
    return false;
  }

  private static void assertRunning(JsonNode status, int tasks) {
    assertEquals("RUNNING", status.path("connector").path("state").asText());
    assertEquals(tasks, status.path("tasks").size());
    for (JsonNode task : status.path("tasks")) assertEquals("RUNNING", task.path("state").asText());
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
    return value == null ? "" : value;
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
        if (!output.startsWith(destination)) throw new IOException("ZIP entry escapes extraction root: " + entry.getName());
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
    AssertionError timeout = new AssertionError("Timed out waiting for " + description + "; last value=" + last);
    if (lastFailure != null) timeout.initCause(lastFailure);
    throw timeout;
  }

  private static void deleteRecursively(Path root) throws IOException {
    if (!Files.exists(root)) return;
    try (Stream<Path> paths = Files.walk(root)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
    }
  }

  @FunctionalInterface
  private interface CheckedRunnable {
    void run() throws Exception;
  }
}
