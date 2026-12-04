package io.automq.connect.pinecone;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.util.RawValue;
import com.google.protobuf.NullValue;
import com.google.protobuf.Value;
import io.automq.connect.formatter.json.JsonFormatter;
import io.automq.connect.formatter.json.JsonFormatterProvider;
import io.automq.connect.utils.Strings;
import io.pinecone.proto.Vector;
import java.io.UnsupportedEncodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class VectorConverter {
    private static final Logger log = LoggerFactory.getLogger(VectorConverter.class);
    private static final String VALUES = "values";
    private static final String METADATA = "metadata";
    private static final String ID = "id";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final JsonFormatter formatter =
            (JsonFormatter) new JsonFormatterProvider().create(Map.of());

    public Vector extractVectorFromStruct(
            Struct record, boolean useEmbedding, List<Float> embedding) {
        List<Float> values = useEmbedding ? embedding : getValuesArray(record);
        Map<String, Object> metadata = null;
        try {
            metadata = record.getMap(METADATA);
        } catch (NullPointerException | DataException e) {
            log.debug("Metadata key not found or not of type Struct:", e);
        }
        if (useEmbedding) {
            if (metadata == null) {
                metadata = new HashMap<>();
            }
            try {
                metadata.put("value_string", OBJECT_MAPPER.writeValueAsString(record));
            } catch (JsonProcessingException e) {
                log.warn("Not able to convert value to string", e);
            }
        }
        return buildVector(getVectorId(record), values, metadata);
    }

    public Vector extractVectorsFromMap(
            Map<String, Object> record, boolean useEmbedding, List<Float> embedding) {
        String id = (String) record.get(ID);
        if (Strings.isNullOrBlank(id)) {
            id = generateId();
        }
        List<Float> values = useEmbedding ? embedding : numericValues((List<?>) record.get(VALUES));
        Map<String, Object> metadata = null;
        try {
            metadata = readMetadata(record);
        } catch (NullPointerException | DataException e) {
            log.debug("Metadata key not found or not of type Struct:", e);
        }
        if (useEmbedding) {
            if (metadata == null) {
                metadata = new HashMap<>();
            }
            metadata.putAll(record);
        }
        return buildVector(id, values, metadata);
    }

    public Vector extractVectorFromString(
            String value, boolean useEmbedding, List<Float> embedding) {
        Map<String, Object> record;
        try {
            record = OBJECT_MAPPER.readValue(value, new TypeReference<>() {});
        } catch (Exception e) {
            if (!useEmbedding) {
                throw new DataException(
                        "Exception while parsing kafka value. Kafka value should be a valid JSON string.");
            }
            log.warn("Not a valid Json String");
            record = Map.of();
        }
        return extractVectorsFromMap(record, useEmbedding, embedding);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> readMetadata(Map<String, Object> record) {
        return (Map<String, Object>) record.get(METADATA);
    }

    private List<Float> numericValues(List<?> rawValues) {
        List<Float> values = new ArrayList<>();
        for (Object value : rawValues) {
            values.add(Float.parseFloat(String.valueOf(value)));
        }
        return values;
    }

    private String getVectorId(Struct record) {
        String id;
        try {
            id = record.getString(ID);
        } catch (DataException e) {
            return generateId();
        }
        return Strings.isNullOrBlank(id) ? generateId() : id;
    }

    private List<Float> getValuesArray(Struct record) {
        try {
            return record.getArray(VALUES);
        } catch (DataException e) {
            throw new DataException("Required field 'values' is not of type Array.", e);
        } catch (NullPointerException e) {
            throw new NullPointerException("Required field 'values' cannot be null.");
        }
    }

    private String generateId() {
        log.warn("No id is present in records. Generating random UUID for ID value");
        UUID id = UUID.randomUUID();
        log.trace("UUID generated - {}", id);
        return id.toString();
    }

    private Vector buildVector(String id, List<Float> values, Map<String, Object> metadata) {
        com.google.protobuf.Struct.Builder fields = com.google.protobuf.Struct.newBuilder();
        if (metadata != null) {
            metadata.forEach((key, value) -> fields.putFields(key, metadataValue(value)));
        }
        return Vector.newBuilder().setId(id).addAllValues(values).setMetadata(fields).build();
    }

    private Value metadataValue(Object value) {
        Value.Builder field = Value.newBuilder();
        if (value == null) {
            field.setNullValue(NullValue.NULL_VALUE);
        } else if (value instanceof Boolean bool) {
            field.setBoolValue(bool);
        } else if (value instanceof Integer
                || value instanceof Long
                || value instanceof Float
                || value instanceof Double) {
            field.setNumberValue(Double.parseDouble(String.valueOf(value)));
        } else {
            field.setStringValue(String.valueOf(value));
        }
        return field.build();
    }

    public String convertRecordToPayloadString(SinkRecord record)
            throws UnsupportedEncodingException {
        Schema keySchema =
                record.keySchema() == null ? deduceSchema(record.key()) : record.keySchema();
        Schema valueSchema =
                record.valueSchema() == null ? deduceSchema(record.value()) : record.valueSchema();
        Schema schema =
                SchemaBuilder.struct()
                        .name("sinkrecord")
                        .field("key", keySchema)
                        .field("value", valueSchema)
                        .field("timestamp", Schema.OPTIONAL_INT64_SCHEMA)
                        .field("topic", Schema.OPTIONAL_STRING_SCHEMA)
                        .field("partition", Schema.OPTIONAL_INT32_SCHEMA)
                        .field("offset", Schema.OPTIONAL_INT64_SCHEMA)
                        .build();
        Struct value =
                new Struct(schema)
                        .put(
                                "key",
                                keySchema == Schema.STRING_SCHEMA
                                        ? convertKeyToString(record)
                                        : record.key())
                        .put(
                                "value",
                                valueSchema == Schema.STRING_SCHEMA
                                        ? convertValueToString(record)
                                        : record.value())
                        .put("timestamp", record.timestamp())
                        .put("topic", record.topic())
                        .put("partition", record.kafkaPartition())
                        .put("offset", record.kafkaOffset());
        RawValue json =
                new RawValue(
                        new String(
                                formatter.formatValue(record.topic(), schema, value),
                                StandardCharsets.UTF_8));
        try {
            return OBJECT_MAPPER.writeValueAsString(json);
        } catch (JsonProcessingException e) {
            throw new ConnectException("Error converting record to payload string", e);
        }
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
