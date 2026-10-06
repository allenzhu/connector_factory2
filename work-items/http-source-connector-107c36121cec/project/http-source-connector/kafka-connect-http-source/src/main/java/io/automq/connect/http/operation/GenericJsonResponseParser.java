package io.automq.connect.http.operation;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ValueNode;

import io.automq.connect.http.config.HttpOffsetMode;
import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.OperationResult;
import io.automq.connect.operations.http.operation.JsonResponseParser;

import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

public class GenericJsonResponseParser extends JsonResponseParser<GenericHttpOperationContext> {
    private static final Logger log = LoggerFactory.getLogger(GenericJsonResponseParser.class);
    private final HttpSourceConnectorConfig config;
    private final JsonPointer responseDataJsonPointer;
    private final JsonPointer offsetJsonPointer;

    public GenericJsonResponseParser(HttpSourceConnectorConfig config) {
        this.config = config;
        this.responseDataJsonPointer =
                JsonPointer.compile((String) config.getHttpResponseDataJsonPointer());
        this.offsetJsonPointer = JsonPointer.compile((String) config.getHttpOffsetJsonPointer());
    }

    public void parseResponse(
            HttpRequestBase request,
            HttpEntity responseEntity,
            OperationResult<GenericHttpOperationContext> result)
            throws IOException, InterruptedException {
        try (InputStream stream = responseEntity.getContent(); ) {
            JsonNode rootNode;
            try {
                rootNode = this.mapper.readTree(stream);
            } catch (IOException e) {
                log.error(
                        "Received a response which doesn't contain a valid JSON entity.",
                        (Throwable) e);
                throw new ConnectException(
                        "Failed to parse response, the response is not a valid JSON entity.",
                        (Throwable) e);
            }
            JsonNode dataNode = rootNode.at(this.responseDataJsonPointer);
            if (dataNode instanceof MissingNode) {
                log.error(
                        "Received a response for which http.response.data.json.pointer is invalid");
                throw new ConnectException(
                        "http.response.data.json.pointer is invalid for the JSON response received"
                            + " for the request made with offset: "
                                + result.offsetFromLastRecord().get("offset"));
            }
            this.parseResponseData(rootNode, dataNode, result);
        }
    }

    protected void parseResponseData(
            JsonNode rootNode,
            JsonNode dataNode,
            OperationResult<GenericHttpOperationContext> result)
            throws IOException, InterruptedException {
        try (JsonParser parser = this.jsonFactory.createParser(dataNode.toString()); ) {
            this.parseObjectOrArray(null, parser, result);
        }
    }

    public void parseArray(
            String fieldName,
            JsonParser parser,
            OperationResult<GenericHttpOperationContext> result)
            throws IOException, InterruptedException {
        JsonToken token = parser.nextToken();
        while (token == JsonToken.START_OBJECT || token.isScalarValue()) {
            this.parseObject(null, parser, result);
            token = parser.nextToken();
        }
    }

    protected Map<String, ?> offsetsForValue(
            JsonNode node, SchemaAndValue schemaAndValue, Map<String, ?> previousOffsets) {
        HashMap<String, String> offset = new HashMap<String, String>();
        if (this.config.getHttpOffsetMode().equals((Object) HttpOffsetMode.SIMPLE_INCREMENTING)) {
            offset.put(
                    "offset",
                    String.valueOf(Integer.parseInt((String) previousOffsets.get("offset")) + 1));
        } else if (this.config.getHttpOffsetMode().equals((Object) HttpOffsetMode.CHAINING)) {
            JsonNode offsetNode = node.at(this.offsetJsonPointer);
            if (!(offsetNode instanceof ValueNode)
                    || offsetNode instanceof MissingNode
                    || offsetNode instanceof NullNode) {
                log.error("Received a response for which http.offset.json.pointer is invalid.");
                throw new ConnectException(
                        "http.offset.json.pointer points to an invalid offset value for the JSON"
                            + " response received for the record with previous offset: "
                                + previousOffsets.get("offset")
                                + ". The pointer should point to a valid JSON value (and not an"
                                + " array, object or null value).");
            }
            String value = offsetNode.toString();
            if (!this.config.useHttpOffsetJsonPointerAsString()) {
                value = offsetNode.asText();
            }
            offset.put("offset", value);
        }
        return offset;
    }
}
