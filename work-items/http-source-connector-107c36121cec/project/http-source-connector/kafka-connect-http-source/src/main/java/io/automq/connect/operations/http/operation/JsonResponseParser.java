package io.automq.connect.operations.http.operation;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.operations.OperationResult;
import io.automq.connect.operations.http.json.JsonParser;
import io.automq.connect.operations.http.json.JsonSchemaDetector;

import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.entity.ContentType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.source.SourceRecord;

import java.io.IOException;
import java.io.InputStream;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class JsonResponseParser<ContextT extends HttpOperationContext<?>> implements HttpResponseParser<ContextT> {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final JsonFactory JSON_FACTORY = new JsonFactory();
    private final Map<String, ValueParser> parsersByFieldName = new HashMap<String, ValueParser>();
    private final JsonParser parser = new JsonParser();
    private final JsonSchemaDetector schemaDetector = this.createSchemaDetector();
    protected final ObjectMapper mapper = this.createObjectMapper();
    protected final JsonFactory jsonFactory = this.createJsonFactory();

    public JsonResponseParser() {
        this.registerHandlers();
    }

    @Override
    public List<ContentType> supportedContentTypes() {
        return Collections.singletonList(ContentType.APPLICATION_JSON);
    }

    protected void registerHandlers() {}

    public JsonResponseParser registerHandler(String fieldName, ValueParser parser) {
        this.parsersByFieldName.put(fieldName, parser);
        return this;
    }

    protected ValueParser valueParser(String fieldName, ValueParser defaultParser) {
        return this.parsersByFieldName.getOrDefault(fieldName, defaultParser);
    }

    protected JsonSchemaDetector createSchemaDetector() {
        return JsonSchemaDetector.create().build();
    }

    protected ObjectMapper createObjectMapper() {
        return MAPPER;
    }

    protected JsonFactory createJsonFactory() {
        return JSON_FACTORY;
    }

    @Override
    public void parseResponse(
            HttpRequestBase request, HttpEntity responseEntity, OperationResult<ContextT> result)
            throws IOException, InterruptedException {
        boolean parseFields = !this.parsersByFieldName.isEmpty();
        try (InputStream stream = responseEntity.getContent();
                com.fasterxml.jackson.core.JsonParser parser =
                        this.jsonFactory.createParser(stream); ) {
            JsonToken firstToken = parser.nextToken();
            if (firstToken == JsonToken.START_ARRAY) {
                this.parseArray(null, parser, result);
            } else if (parseFields && firstToken == JsonToken.START_OBJECT) {
                while (parser.nextToken() == JsonToken.FIELD_NAME) {
                    String fieldName = parser.currentName();
                    ValueParser function = this.valueParser(fieldName, this::parseObjectOrArray);
                    function.parse(fieldName, parser, result);
                }
            } else {
                this.parseObject(null, parser, result);
            }
        }
    }

    public void parseObjectOrArray(
            String fieldName,
            com.fasterxml.jackson.core.JsonParser parser,
            OperationResult<ContextT> result)
            throws IOException, InterruptedException {
        if (parser.nextToken() == JsonToken.START_ARRAY) {
            this.parseArray(fieldName, parser, result);
        } else {
            this.parseObject(fieldName, parser, result);
        }
    }

    public void parseArray(
            String fieldName,
            com.fasterxml.jackson.core.JsonParser parser,
            OperationResult<ContextT> result)
            throws IOException, InterruptedException {
        while (parser.nextToken() == JsonToken.START_OBJECT) {
            this.parseObject(null, parser, result);
        }
    }

    public void parseObject(
            String fieldName,
            com.fasterxml.jackson.core.JsonParser parser,
            OperationResult<ContextT> result)
            throws IOException, InterruptedException {
        JsonNode node = (JsonNode) this.mapper.readValue(parser, JsonNode.class);
        if (node != null) {
            this.parseJsonNode(node, result);
        }
    }

    protected void parseJsonNode(JsonNode node, OperationResult<ContextT> result)
            throws IOException, InterruptedException {
        assert (node != null);
        Schema valueSchema = this.valueSchema();
        SchemaAndValue schemaAndValue =
                valueSchema != null
                        ? this.parser.parse(node, valueSchema)
                        : this.parser.parse(node, this.schemaDetector);
        Object key = null;
        Object value = schemaAndValue.value();
        valueSchema = schemaAndValue.schema();
        Schema keySchema = this.keySchema();
        if (keySchema != null) {
            key = this.parser.extractKey(keySchema, value);
        }
        Map<String, ?> offset =
                this.offsetsForValue(node, schemaAndValue, result.offsetFromLastRecord());
        SourceRecord record =
                new SourceRecord(
                        ((HttpOperationContext) result.context()).partition(),
                        offset,
                        ((HttpOperationContext) result.context()).topicName(),
                        keySchema,
                        key,
                        valueSchema,
                        value);
        if (result.enqueueRecord(record)) {
            this.afterEnqueueRecord(record);
        } else {
            this.afterSkippingRecord(record);
        }
    }

    protected void afterEnqueueRecord(SourceRecord record) {}

    protected void afterSkippingRecord(SourceRecord record) {}

    protected Schema keySchema() {
        return null;
    }

    protected Schema valueSchema() {
        return null;
    }

    protected Map<String, ?> offsetsForValue(
            JsonNode node, SchemaAndValue schemaAndValue, Map<String, ?> previousOffsets) {
        return previousOffsets;
    }

    @FunctionalInterface
    public static interface ValueParser {
        public void parse(
                String var1, com.fasterxml.jackson.core.JsonParser var2, OperationResult var3)
                throws IOException, InterruptedException;
    }
}
