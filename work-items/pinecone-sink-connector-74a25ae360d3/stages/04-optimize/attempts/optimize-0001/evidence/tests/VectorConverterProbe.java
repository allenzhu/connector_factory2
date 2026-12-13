import io.automq.connect.pinecone.VectorConverter;
import io.pinecone.proto.Vector;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.connect.errors.DataException;

class VectorConverterProbe {
    public static void main(String[] args) {
        VectorConverter converter = new VectorConverter();
        List<Float> embedding = List.of(0.125f, -0.25f);
        int failures = 0;
        failures += check("azure-plain-text", () -> {
            Vector vector = converter.extractVectorFromString("fixture text", true, embedding);
            require(vector.getValuesList().equals(embedding), "Azure embedding must be retained");
            require(vector.getMetadata().getFieldsCount() == 0, "Plain text must produce empty metadata");
            require(UUID.fromString(vector.getId()).version() == 4, "Plain text must get a random UUID");
        });
        failures += check("non-azure-invalid-json", () -> {
            try {
                converter.extractVectorFromString("fixture text", false, List.of());
                throw new AssertionError("Expected DataException for invalid JSON");
            } catch (DataException expected) {
                require(expected.getMessage().endsWith("Kafka value should be a valid JSON string."),
                    "Expected the safe, generic JSON parsing error");
                require(!expected.toString().contains("fixture text"), "Record text must stay out of the error");
            }
        });
        failures += check("azure-json-metadata", () -> {
            String text = "{\"id\":\"x\",\"metadata\":{\"category\":\"sample\"}}";
            verifyMetadata(converter.extractVectorFromString(text, true, embedding));
        });
        failures += check("azure-map-metadata", () -> {
            Map<String, Object> metadata = new LinkedHashMap<>();
            metadata.put("category", "sample");
            Map<String, Object> record = new LinkedHashMap<>();
            record.put("id", "x");
            record.put("metadata", metadata);
            verifyMetadata(converter.extractVectorsFromMap(record, true, embedding));
        });
        if (failures > 0) {
            throw new AssertionError(failures + " compatibility assertion(s) failed");
        }
    }

    private static void verifyMetadata(Vector vector) {
        require(vector.getMetadata().getFieldsOrThrow("category").getStringValue().equals("sample"),
            "Metadata categories must be retained");
        require(vector.getMetadata().getFieldsOrThrow("metadata").getStringValue()
                .equals("{category=sample, id=x, metadata=(this Map)}"),
            "Metadata string must preserve the original field order and self-reference");
    }

    private static int check(String label, Runnable test) {
        try {
            test.run();
            System.out.println("PASS " + label);
            return 0;
        } catch (AssertionError | RuntimeException failure) {
            System.err.println("FAIL " + label);
            failure.printStackTrace(System.err);
            return 1;
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
