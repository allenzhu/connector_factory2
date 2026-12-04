package io.automq.connect.pinecone;

import com.fasterxml.jackson.core.JsonEncoding;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.util.RawValue;
import com.google.common.collect.Maps;
import com.google.protobuf.NullValue;
import com.google.protobuf.Value;
import io.automq.connect.formatter.json.JsonFormatter;
import io.automq.connect.formatter.json.JsonFormatterProvider;
import io.automq.connect.utils.Strings;
import io.pinecone.proto.Vector;
import java.io.UnsupportedEncodingException;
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
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private final JsonFormatter formatter = (JsonFormatter)new JsonFormatterProvider().create((Map)Maps.newHashMap());

    public Vector extractVectorFromStruct(Struct recordStruct, boolean isOpenAiMode, List<Float> embeddingValues)
        throws DataException {
        List<Float> valuesArray = isOpenAiMode ? embeddingValues : this.getValuesArray(recordStruct);
        Map<String, Object> metadataMap = null;
        try {
            metadataMap = recordStruct.getMap(METADATA);
        }
        catch (NullPointerException | DataException ex) {
            log.debug("Metadata key not found or not of type Struct:", ex);
        }
        if (isOpenAiMode) {
            try {
                if (metadataMap == null) {
                    metadataMap = new HashMap<String, Object>();
                }
                metadataMap.put("value_string", objectMapper.writeValueAsString((Object)recordStruct));
            }
            catch (JsonProcessingException e) {
                log.warn("Not able to convert value to string", e);
            }
        }
        String vectorId = this.getVectorId(recordStruct);
        return this.getVectorFromData(vectorId, valuesArray, this.getMetadata(metadataMap));
    }

    public Vector extractVectorsFromMap(Map<String, Object> recordMap, boolean isOpenAiMode,
        List<Float> embeddingValues) {
        String id = (String)recordMap.get(ID);
        if (Strings.isNullOrBlank((String)id)) {
            log.warn("No id is present in records. Generating random UUID for ID value");
            id = this.getUuid();
        }
        List<Float> valuesArray = new ArrayList();
        if (isOpenAiMode) {
            valuesArray = embeddingValues;
        } else {
            for (Object val : (List)recordMap.get(VALUES)) {
                valuesArray.add(Float.valueOf(Float.parseFloat(String.valueOf(val))));
            }
        }
        Map<String, Object> metadataMap = null;
        try {
            metadataMap = (HashMap<String, Object>)recordMap.get(METADATA);
        }
        catch (NullPointerException | DataException ex) {
            log.debug("Metadata key not found or not of type Struct:", ex);
        }
        if (isOpenAiMode) {
            if (metadataMap == null) {
                metadataMap = new HashMap<String, Object>();
            }
            for (Map.Entry<String, Object> entry : recordMap.entrySet()) {
                metadataMap.put(entry.getKey(), entry.getValue());
            }
        }
        return this.getVectorFromData(id, valuesArray, this.getMetadata(metadataMap));
    }

    public Vector extractVectorFromString(String value, boolean isOpenAiMode, List<Float> embeddingValues) {
        Map<String, Object> valueMap;
        try {
            valueMap = (Map)objectMapper.readValue(value, Map.class);
        }
        catch (Exception e) {
            if (isOpenAiMode) {
                log.warn("Not a valid Json String", e);
            }
            throw new DataException("Exception while parsing kafka value. Kafka value should be a valid JSON string.");
        }
        String id = (String)valueMap.get(ID);
        if (Strings.isNullOrBlank((String)id)) {
            log.warn("No id is present in records. Generating random UUID for ID value");
            id = this.getUuid();
        }
        List<Float> valuesArray = new ArrayList();
        if (isOpenAiMode) {
            valuesArray = embeddingValues;
        } else {
            for (Object val : (List)valueMap.get(VALUES)) {
                valuesArray.add(Float.valueOf(Float.parseFloat(String.valueOf(val))));
            }
        }
        Map<String, Object> metadataMap = new HashMap();
        try {
            metadataMap = (Map)valueMap.get(METADATA);
        }
        catch (NullPointerException | DataException ex) {
            log.debug("Metadata key not found or not of type Struct:", ex);
        }
        if (isOpenAiMode) {
            if (metadataMap == null) {
                metadataMap = new HashMap();
            }
            for (Map.Entry<String, Object> entry : valueMap.entrySet()) {
                metadataMap.put(entry.getKey(), entry.getValue());
            }
        }
        return this.getVectorFromData(id, valuesArray, this.getMetadata(metadataMap));
    }

    private Value deduceValue(Object value) {
        if (value == null) {
            return Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build();
        }
        if (value instanceof Boolean) {
            return Value.newBuilder().setBoolValue(Boolean.parseBoolean(String.valueOf(value))).build();
        }
        if (value instanceof Integer) {
            return Value.newBuilder().setNumberValue(Double.parseDouble(String.valueOf(value))).build();
        }
        if (value instanceof Long) {
            return Value.newBuilder().setNumberValue(Double.parseDouble(String.valueOf(value))).build();
        }
        if (value instanceof Float) {
            return Value.newBuilder().setNumberValue(Double.parseDouble(String.valueOf(value))).build();
        }
        if (value instanceof Double) {
            return Value.newBuilder().setNumberValue(Double.parseDouble(String.valueOf(value))).build();
        }
        if (value instanceof String) {
            return Value.newBuilder().setStringValue(String.valueOf(value)).build();
        }
        return Value.newBuilder().setStringValue(String.valueOf(value)).build();
    }

    private String getVectorId(Struct recordStruct) {
        try {
            String name = recordStruct.getString(ID);
            if (Strings.isNullOrBlank((String)name)) {
                log.warn("No id is present in records. Generating random UUID for ID value");
                UUID uuid = UUID.randomUUID();
                return uuid.toString();
            }
            return name;
        }
        catch (DataException ex) {
            log.warn("No id is present in records. Generating random UUID for ID value");
            return this.getUuid();
        }
    }

    private com.google.protobuf.Struct getMetadata(Map<String, Object> metadataMap) {
        HashMap<String, Value> metadataFinalMap = new HashMap<String, Value>();
        if (metadataMap != null) {
            for (Map.Entry<String, Object> entry : metadataMap.entrySet()) {
                metadataFinalMap.put(entry.getKey(), this.deduceValue(entry.getValue()));
            }
        }
        return com.google.protobuf.Struct.newBuilder().putAllFields(metadataFinalMap).build();
    }

    private List<Float> getValuesArray(Struct recordStruct) {
        try {
            return recordStruct.getArray(VALUES);
        }
        catch (DataException ex) {
            throw new DataException("Required field 'values' is not of type Array.", (Throwable)ex);
        }
        catch (NullPointerException npe) {
            throw new NullPointerException("Required field 'values' cannot be null.");
        }
    }

    private String getUuid() {
        UUID uuid = UUID.randomUUID();
        log.trace("UUID generated - {}", (Object)uuid);
        return uuid.toString();
    }

    private Vector getVectorFromData(String vectorId, List<Float> values, com.google.protobuf.Struct metadataStruct) {
        return Vector.newBuilder().addAllValues(values).setId(vectorId).setMetadata(metadataStruct).build();
    }

    public String convertRecordToPayloadString(SinkRecord record) throws UnsupportedEncodingException {
        Schema recordSchema = this.getRecordSchema(record);
        Struct recordStruct = this.getRecordStruct(record, recordSchema);
        RawValue rawValue = new RawValue(new String(this.formatter.formatValue(record.topic(), recordSchema, (
            Object)recordStruct), String.valueOf(JsonEncoding.UTF8)));
        try {
            return objectMapper.writeValueAsString((Object)rawValue);
        }
        catch (JsonProcessingException e) {
            throw new ConnectException("Error converting record to payload string", (Throwable)e);
        }
    }

    private Schema deducedKeySchema(SinkRecord record) {
        Schema deducedKeySchema = record.keySchema();
        if (deducedKeySchema == null) {
            deducedKeySchema = this.deduceSchema(record.key());
        }
        return deducedKeySchema;
    }

    private Schema deducedValueSchema(SinkRecord record) {
        Schema deducedValueSchema = record.valueSchema();
        if (deducedValueSchema == null) {
            deducedValueSchema = this.deduceSchema(record.value());
        }
        return deducedValueSchema;
    }

    private Schema getRecordSchema(SinkRecord record) {
        SchemaBuilder recordSchemaBuilder = SchemaBuilder.struct().name("sinkrecord").field("key", this
            .deducedKeySchema(record)).field("value", this.deducedValueSchema(record)).field("timestamp",
            Schema.OPTIONAL_INT64_SCHEMA).field("topic", Schema.OPTIONAL_STRING_SCHEMA).field("partition",
            Schema.OPTIONAL_INT32_SCHEMA).field("offset", Schema.OPTIONAL_INT64_SCHEMA);
        return recordSchemaBuilder.build();
    }

    protected String convertKeyToString(SinkRecord record) {
        return record.key().toString();
    }

    protected String convertValueToString(SinkRecord record) {
        return record.value().toString();
    }

    private Struct getRecordStruct(SinkRecord record, Schema recordSchema) {
        return new Struct(recordSchema).put("key", this.deducedKeySchema(record) == Schema.STRING_SCHEMA ? this
            .convertKeyToString(record) : record.key()).put("value", this.deducedValueSchema(record) ==
            Schema.STRING_SCHEMA ? this.convertValueToString(record) : record.value()).put("timestamp", (Object)record
            .timestamp()).put("topic", (Object)record.topic()).put("partition", (Object)record.kafkaPartition())
            .put("offset", (Object)record.kafkaOffset());
    }

    private Schema deduceSchema(Object value) {
        if (value == null) {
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
        return value instanceof String ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA;
    }
}

