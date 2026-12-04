import io.automq.connect.formatter.api.FormatterProvider;
import io.automq.connect.pinecone.PineconeSinkConnector;
import io.automq.connect.pinecone.PineconeSinkConnectorConfig;
import io.automq.connect.pinecone.PineconeSinkTask;
import io.automq.connect.pinecone.VectorConverter;
import io.pinecone.proto.Vector;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;

class OptimizeProbe {
    public static void main(String[] arguments) {
        switch (arguments[0]) {
            case "unit" -> {
                configValuesAndValidation();
                vectorMapping();
                malformedVector();
            }
            case "plain-text" -> embeddingFromPlainText();
            case "map-metadata" -> interfaceTypedMetadata();
            case "dynamic" -> serviceProviders();
            default -> throw new AssertionError("Unknown probe");
        }
    }

    static void configValuesAndValidation() {
        var config = new PineconeSinkConnectorConfig(Map.of(
                "pinecone.endpoint", "https://pinecone.test:443",
                "pinecone.api.key", "synthetic",
                "behavior.on.error", "lOg"));
        check(config.behaviorOnError() == PineconeSinkConnectorConfig.BehaviorOnError.LOG, "error mode");
        check(!config.isAzureOpenAi(), "default Azure mode");
        check(config.namespace().isEmpty(), "default namespace");
        checkThrows(ConfigException.class,
                () -> new PineconeSinkConnectorConfig(Map.of(
                        "pinecone.endpoint", "http://pinecone.test",
                        "pinecone.api.key", "synthetic")));
        System.out.println("PASS configValuesAndValidation");
    }

    static void vectorMapping() {
        VectorConverter converter = new VectorConverter();
        Vector vector = converter.extractVectorFromString(
                """
                {"id":"unit-a","values":[0.25,-0.5],"metadata":{"category":"test"}}
                """,
                false,
                List.of());
        check(vector.getId().equals("unit-a"), "map vector ID");
        check(vector.getValuesList().equals(List.of(0.25f, -0.5f)), "map vector coordinates");
        check(vector.getMetadata().getFieldsOrThrow("category").getStringValue().equals("test"),
                "map vector metadata");
        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.STRING_SCHEMA)
                .field("values", SchemaBuilder.array(Schema.FLOAT32_SCHEMA).build())
                .field("metadata", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.BOOLEAN_SCHEMA).build())
                .build();
        Struct struct = new Struct(schema).put("id", "unit-b").put("values", List.of(0.5f))
                .put("metadata", Map.of("flag", true));
        Vector fromStruct = converter.extractVectorFromStruct(struct, false, List.of());
        check(fromStruct.getId().equals("unit-b"), "struct vector ID");
        check(fromStruct.getValuesList().equals(List.of(0.5f)), "struct vector coordinates");
        check(fromStruct.getMetadata().getFieldsOrThrow("flag").getBoolValue(), "struct vector metadata");
        System.out.println("PASS vectorMapping");
    }

    static void malformedVector() {
        VectorConverter converter = new VectorConverter();
        checkThrows(DataException.class, () -> converter.extractVectorFromString("{", false, List.of()));
        System.out.println("PASS malformedVector");
    }

    static void embeddingFromPlainText() {
        Vector vector = new VectorConverter().extractVectorFromString("plain input", true, List.of(1.25f));
        UUID.fromString(vector.getId());
        check(vector.getValuesList().equals(List.of(1.25f)), "plain text embedding coordinates");
        check(vector.getMetadata().getFieldsCount() == 0, "plain text metadata");
        System.out.println("PASS embeddingFromPlainText");
    }

    static void interfaceTypedMetadata() {
        Vector vector = new VectorConverter().extractVectorsFromMap(
                Map.of("id", "v", "values", List.of(1), "metadata", Map.of("a", "b")), false, List.of());
        check(vector.getMetadata().getFieldsOrThrow("a").getStringValue().equals("b"), "interface-typed metadata");
        System.out.println("PASS interfaceTypedMetadata");
    }

    static void serviceProviders() {
        Connector connector = ServiceLoader.load(Connector.class).findFirst().orElseThrow();
        check(connector.getClass() == PineconeSinkConnector.class, "connector SPI");
        check(connector.taskClass() == PineconeSinkTask.class, "task class");
        check(connector.version().equals("1.1.1"), "resource version");
        check(connector.taskClass().getDeclaredConstructors().length > 0, "task linkage");
        FormatterProvider provider = ServiceLoader.load(FormatterProvider.class).findFirst().orElseThrow();
        check(provider.getClass().getName().equals("io.automq.connect.formatter.json.JsonFormatterProvider"),
                "formatter SPI");
        byte[] json = provider.create(Map.of()).formatValue("unit", Schema.STRING_SCHEMA, "probe");
        check(new String(json, StandardCharsets.UTF_8).equals("\"probe\""), "formatter linkage");
        System.out.println("PASS serviceProviders");
    }

    static void check(boolean condition, String label) {
        if (!condition) {
            throw new AssertionError(label);
        }
    }

    static void checkThrows(Class<? extends RuntimeException> type, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            if (type.isInstance(e)) {
                return;
            }
            throw e;
        }
        throw new AssertionError("Expected " + type.getName());
    }
}
