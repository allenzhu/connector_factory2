package io.automq.connect.pinecone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Value;
import io.automq.connect.formatter.api.FormatterProvider;
import io.automq.connect.formatter.json.JsonFormatterProvider;
import io.automq.connect.formatter.json.JsonFormatterConfig;
import io.automq.connect.utils.validators.Validators;
import io.pinecone.proto.Vector;
import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

/** Local coverage of the behavior anchors; the complete worker baseline runs in E2E. */
class PineconeBehaviorTest {
    private final VectorConverter converter = new VectorConverter();

    @Test
    void mapsVectorValuesAndPreservesOriginalMetadataTypes() {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("label", "sample");
        metadata.put("count", 2);
        metadata.put("enabled", true);
        metadata.put("missing", null);
        metadata.put("labels", List.of("a", "b"));
        Vector vector = converter.extractVectorsFromMap(Map.of("id", "vector-1", "values", List.of(0.25, 0.5,
                0.75), "metadata", metadata), false, null);
        assertEquals("vector-1", vector.getId());
        assertEquals(List.of(0.25f, 0.5f, 0.75f), vector.getValuesList());
        Map<String, Value> fields = vector.getMetadata().getFieldsMap();
        assertEquals("sample", fields.get("label").getStringValue());
        assertEquals(2.0, fields.get("count").getNumberValue());
        assertEquals(true, fields.get("enabled").getBoolValue());
        assertEquals(Value.KindCase.NULL_VALUE, fields.get("missing").getKindCase());
        assertEquals(Value.KindCase.STRING_VALUE, fields.get("labels").getKindCase());
        assertEquals("[a, b]", fields.get("labels").getStringValue());
    }

    @Test
    void stringRecordsWithoutIdsReceiveUuid() {
        Vector vector = converter.extractVectorFromString("{\"values\":[0.25,0.5],\"metadata\":{\"text\":\"sample\"}}",
                false, null);
        assertEquals(vector.getId(), UUID.fromString(vector.getId()).toString());
        assertEquals(List.of(0.25f, 0.5f), vector.getValuesList());
        assertEquals("sample", vector.getMetadata().getFieldsOrThrow("text").getStringValue());
    }

    @Test
    void rejectsInvalidJson() {
        assertThrows(DataException.class, () -> converter.extractVectorFromString("invalid", false, null));
    }

    @Test
    void structSchemaEvolutionKeepsVectorFields() {
        Schema schema = SchemaBuilder.struct().field("id", Schema.STRING_SCHEMA)
                .field("values", SchemaBuilder.array(Schema.FLOAT32_SCHEMA).build())
                .field("new_optional_field", Schema.OPTIONAL_STRING_SCHEMA).build();
        Struct value = new Struct(schema).put("id", "schema-2").put("values", List.of(0.25f, 0.5f));
        Vector vector = converter.extractVectorFromStruct(value, false, null);
        assertEquals("schema-2", vector.getId());
        assertEquals(List.of(0.25f, 0.5f), vector.getValuesList());
        assertEquals(0, vector.getMetadata().getFieldsCount());
    }

    @Test
    void missingStructIdUsesUuidFallback() {
        Schema schema = SchemaBuilder.struct().field("values", SchemaBuilder.array(Schema.FLOAT32_SCHEMA).build())
                .build();
        Vector vector = converter.extractVectorFromStruct(new Struct(schema).put("values", List.of(0.25f)), false,
                null);
        assertEquals(vector.getId(), UUID.fromString(vector.getId()).toString());
    }

    @Test
    void azureModeUsesEmbeddingsAndIncludesRecordFields() {
        Vector vector = converter.extractVectorsFromMap(Map.of("id", "embedding-1", "text", "sample"), true,
                List.of(0.25f, 0.5f, 0.75f));
        assertEquals(List.of(0.25f, 0.5f, 0.75f), vector.getValuesList());
        assertEquals("sample", vector.getMetadata().getFieldsOrThrow("text").getStringValue());
        assertEquals("embedding-1", vector.getMetadata().getFieldsOrThrow("id").getStringValue());
    }

    @Test
    void formatterServiceIsDiscoverableAndCanSerializeStructRecord() throws Exception {
        assertInstanceOf(JsonFormatterProvider.class, ServiceLoader.load(FormatterProvider.class).findFirst()
                .orElseThrow());
        SinkRecord record = new SinkRecord("records", 0, Schema.STRING_SCHEMA, "key", Schema.STRING_SCHEMA,
                "sample", 5);
        var payload = new ObjectMapper().readTree(converter.convertRecordToPayloadString(record));
        assertEquals("key", payload.path("key").asText());
        assertEquals("sample", payload.path("value").asText());
        assertEquals(5, payload.path("offset").asLong());
    }

    @Test
    void endpointRequiresHttpsAndPasswordsRemainTyped() {
        Map<String, String> settings = settings("FAIL");
        var config = new PineconeSinkConnectorConfig(settings);
        assertEquals("", config.namespace());
        assertEquals(ConfigDef.Type.PASSWORD, config.config().configKeys().get("pinecone.api.key").type);
        assertEquals(ConfigDef.Type.PASSWORD, config.config().configKeys().get("pinecone.openai.api.key").type);
        settings.put("pinecone.endpoint", "http://fixture.invalid");
        assertThrows(ConfigException.class, () -> new PineconeSinkConnectorConfig(settings));
    }

    @Test
    void errorPolicyIsIndependentOfDefaultLocale() {
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertEquals(PineconeSinkConnectorConfig.BehaviorOnError.FAIL,
                    new PineconeSinkConnectorConfig(settings("fail")).behaviorOnError());
            assertEquals(PineconeSinkConnectorConfig.BehaviorOnError.IGNORE,
                    new PineconeSinkConnectorConfig(settings("ignore")).behaviorOnError());
        } finally {
            Locale.setDefault(original);
        }
    }

    @Test
    void formatterConfigDefinitionsCannotMutateSharedState() {
        var definition = JsonFormatterConfig.config();
        definition.define("fixture.extra", ConfigDef.Type.STRING, "value", ConfigDef.Importance.LOW, "Fixture");
        assertFalse(JsonFormatterConfig.config().configKeys().containsKey("fixture.extra"));
    }

    @Test
    void nullUriIsRejectedAsConfigurationError() {
        assertThrows(ConfigException.class, () -> Validators.validUri("https").ensureValid("endpoint", null));
    }

    @Test
    void taskAssignmentPreservesConfigurationAndMigratedEntry() {
        var connector = new PineconeSinkConnector();
        connector.start(settings("IGNORE"));
        var configurations = connector.taskConfigs(2);
        assertEquals(2, configurations.size());
        assertEquals("IGNORE", configurations.get(0).get("behavior.on.error"));
        assertEquals(configurations.get(0), configurations.get(1));
        assertEquals(PineconeSinkTask.class, connector.taskClass());
        assertEquals("1.1.1", connector.version());
        assertFalse(connector.config().configKeys().keySet().stream().anyMatch(key -> key.contains("license")));
    }

    @Test
    void failPolicyRetainsCauseWhileLogAndIgnoreReturnNormally() throws Exception {
        var task = new PineconeSinkTask();
        var handler = PineconeSinkTask.class.getDeclaredMethod("handleException", java.util.Collection.class,
                Exception.class);
        handler.setAccessible(true);
        Exception failure = new IllegalStateException("fixture failure");
        task.config = new PineconeSinkConnectorConfig(settings("FAIL"));
        InvocationTargetException wrapper = assertThrows(InvocationTargetException.class,
                () -> handler.invoke(task, List.of(), failure));
        assertInstanceOf(ConnectException.class, wrapper.getCause());
        assertSame(failure, wrapper.getCause().getCause());
        for (String policy : List.of("LOG", "IGNORE")) {
            task.config = new PineconeSinkConnectorConfig(settings(policy));
            handler.invoke(task, List.of(), failure);
        }
    }

    @Test
    void preCommitKeepsWorkerProvidedOffsetsAndEmptyBatchNeedsNoConnection() {
        var task = new PineconeSinkTask();
        Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(new TopicPartition("records", 0),
                new OffsetAndMetadata(5));
        assertEquals(offsets, task.preCommit(offsets));
        task.put(List.of());
    }

    @Test
    void embeddingPayloadUsesJsonForMapAndPreservesString() throws Exception {
        var task = new PineconeSinkTask();
        var values = task.getRecordValueList(List.of(new SinkRecord("records", 0, null, null, null,
                Map.of("text", "sample"), 0), new SinkRecord("records", 0, null, null, null, "plain text", 1)));
        assertEquals("sample", new ObjectMapper().readTree(values.get(0)).path("text").asText());
        assertEquals("plain text", values.get(1));
        assertNotNull(task.version());
    }

    private static Map<String, String> settings(String errorPolicy) {
        return new HashMap<>(Map.of("pinecone.api.key", "fixture-only", "pinecone.endpoint",
                "https://fixture.invalid", "behavior.on.error", errorPolicy));
    }
}
