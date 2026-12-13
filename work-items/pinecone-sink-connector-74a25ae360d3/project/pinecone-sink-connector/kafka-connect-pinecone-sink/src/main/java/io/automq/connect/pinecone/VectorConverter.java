package io.automq.connect.pinecone;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.NullValue;
import com.google.protobuf.Value;
import io.automq.connect.formatter.api.Formatter;
import io.automq.connect.formatter.json.JsonFormatterProvider;
import io.automq.connect.utils.Strings;
import io.pinecone.proto.Vector;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class VectorConverter {
    private static final Logger LOG = LoggerFactory.getLogger(VectorConverter.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> JSON_MAP = new TypeReference<>() {
    };
    private static final String VALUES = "values";
    private static final String METADATA = "metadata";
    private static final String ID = "id";

    private final Formatter formatter = new JsonFormatterProvider().create(Map.of());

    public Vector extractVectorFromStruct(Struct record, boolean azureMode, List<Float> embedding) {
        List<Float> values = azureMode ? embedding : getValuesArray(record);
        Map<String, Object> metadata = null;
        try {
            metadata = record.getMap(METADATA);
        } catch (NullPointerException | DataException error) {
            LOG.debug("Metadata field is absent or is not a Map", error);
        }
        if (azureMode) {
            metadata = metadata == null ? new HashMap<>() : new HashMap<>(metadata);
            try {
                metadata.put("value_string", MAPPER.writeValueAsString(record));
            } catch (JsonProcessingException error) {
                LOG.warn("Unable to serialize the Struct value for vector metadata", error);
            }
        }
        return buildVector(getVectorId(record), values, getMetadata(metadata));
    }

    public Vector extractVectorsFromMap(Map<?, ?> record, boolean azureMode, List<Float> embedding) {
        String id = vectorId((String) record.get(ID));
        List<Float> values = azureMode ? embedding : convertValues((List<?>) record.get(VALUES));
        @SuppressWarnings("unchecked")
        Map<String, Object> metadata = (Map<String, Object>) record.get(METADATA);
        if (azureMode) {
            if (metadata == null) {
                metadata = new HashMap<>();
            }
            for (Map.Entry<?, ?> field : record.entrySet()) {
                metadata.put((String) field.getKey(), field.getValue());
            }
        }
        return buildVector(id, values, getMetadata(metadata));
    }

    public Vector extractVectorFromString(String text, boolean azureMode, List<Float> embedding) {
        Map<String, Object> record;
        try {
            record = MAPPER.readValue(text, JSON_MAP);
        } catch (JsonProcessingException error) {
            if (!azureMode) {
                throw new DataException(
                    "Exception while parsing kafka value. Kafka value should be a valid JSON string.");
            }
            LOG.warn("Using the embedding for a plain-text Kafka value");
            record = Map.of();
        }
        return extractVectorsFromMap(record, azureMode, embedding);
    }

    private List<Float> convertValues(List<?> values) {
        List<Float> converted = new ArrayList<>(values.size());
        for (Object value : values) {
            converted.add(Float.parseFloat(String.valueOf(value)));
        }
        return converted;
    }

    private List<Float> getValuesArray(Struct record) {
        try {
            return record.getArray(VALUES);
        } catch (DataException error) {
            throw new DataException("Required field 'values' is not of type Array.", error);
        } catch (NullPointerException error) {
            NullPointerException missing = new NullPointerException("Required field 'values' cannot be null.");
            missing.initCause(error);
            throw missing;
        }
    }

    private String getVectorId(Struct record) {
        try {
            return vectorId(record.getString(ID));
        } catch (DataException error) {
            LOG.debug("Unable to read the vector ID from a Struct", error);
            return vectorId(null);
        }
    }

    private String vectorId(String id) {
        if (Strings.isNullOrBlank(id)) {
            LOG.warn("Record has no vector ID. Generating a UUID.");
            return UUID.randomUUID().toString();
        }
        return id;
    }

    private Value deduceValue(Object value) {
        Value.Builder builder = Value.newBuilder();
        if (value == null) {
            builder.setNullValue(NullValue.NULL_VALUE);
        } else if (value instanceof Boolean flag) {
            builder.setBoolValue(flag);
        } else if (value instanceof Integer || value instanceof Long || value instanceof Float
            || value instanceof Double) {
            builder.setNumberValue(Double.parseDouble(String.valueOf(value)));
        } else {
            builder.setStringValue(String.valueOf(value));
        }
        return builder.build();
    }

    private com.google.protobuf.Struct getMetadata(Map<?, ?> metadata) {
        com.google.protobuf.Struct.Builder builder = com.google.protobuf.Struct.newBuilder();
        if (metadata != null) {
            metadata.forEach((key, value) -> builder.putFields((String) key, deduceValue(value)));
        }
        return builder.build();
    }

    private Vector buildVector(String id, List<Float> values, com.google.protobuf.Struct metadata) {
        return Vector.newBuilder().addAllValues(values).setId(id).setMetadata(metadata).build();
    }

    public String convertRecordToPayloadString(SinkRecord record) {
        Schema keySchema = record.keySchema() == null ? deduceSchema(record.key()) : record.keySchema();
        Schema valueSchema = record.valueSchema() == null ? deduceSchema(record.value()) : record.valueSchema();
        Schema schema = SchemaBuilder.struct()
            .name("sinkrecord")
            .field("key", keySchema)
            .field("value", valueSchema)
            .field("timestamp", Schema.OPTIONAL_INT64_SCHEMA)
            .field("topic", Schema.OPTIONAL_STRING_SCHEMA)
            .field("partition", Schema.OPTIONAL_INT32_SCHEMA)
            .field("offset", Schema.OPTIONAL_INT64_SCHEMA)
            .build();
        Object key = keySchema == Schema.STRING_SCHEMA ? convertKeyToString(record) : record.key();
        Object value = valueSchema == Schema.STRING_SCHEMA ? convertValueToString(record) : record.value();
        Struct envelope = new Struct(schema);
        envelope.put("key", key);
        envelope.put("value", value);
        envelope.put("timestamp", record.timestamp());
        envelope.put("topic", record.topic());
        envelope.put("partition", record.kafkaPartition());
        envelope.put("offset", record.kafkaOffset());
        return new String(formatter.formatValue(record.topic(), schema, envelope), StandardCharsets.UTF_8);
    }

    protected String convertKeyToString(SinkRecord record) {
        return record.key().toString();
    }

    protected String convertValueToString(SinkRecord record) {
        return record.value().toString();
    }

    private Schema deduceSchema(Object value) {
        if (value == null || value instanceof String) {
            return Schema.OPTIONAL_STRING_SCHEMA;
        }
        if (value instanceof Boolean) {
            return Schema.OPTIONAL_BOOLEAN_SCHEMA;
        }
        if (value instanceof Integer) {
            return Schema.OPTIONAL_INT32_SCHEMA;
        }
        if (value instanceof Long) {
            return Schema.OPTIONAL_INT64_SCHEMA;
        }
        if (value instanceof Float) {
            return Schema.OPTIONAL_FLOAT32_SCHEMA;
        }
        if (value instanceof Double) {
            return Schema.OPTIONAL_FLOAT64_SCHEMA;
        }
        if (value instanceof byte[]) {
            return Schema.OPTIONAL_BYTES_SCHEMA;
        }
        return Schema.STRING_SCHEMA;
    }
}
