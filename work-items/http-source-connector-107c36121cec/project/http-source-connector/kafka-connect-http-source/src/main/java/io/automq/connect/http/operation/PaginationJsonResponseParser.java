package io.automq.connect.http.operation;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.TextNode;

import io.automq.connect.http.config.HttpOffsetMode;
import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.OperationResult;

import org.apache.http.HttpEntity;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

public class PaginationJsonResponseParser extends GenericJsonResponseParser {
    private static final Logger log = LoggerFactory.getLogger(PaginationJsonResponseParser.class);
    private final JsonPointer nextPageJsonPointer;
    protected String nextPage;
    protected int recordCount;
    protected int remainingRecords;

    public PaginationJsonResponseParser(HttpSourceConnectorConfig config) {
        super(config);
        this.nextPageJsonPointer =
                JsonPointer.compile((String) config.getHttpNextPageJsonPointer());
    }

    @Override
    protected void parseResponseData(
            JsonNode rootNode,
            JsonNode dataNode,
            OperationResult<GenericHttpOperationContext> result)
            throws IOException, InterruptedException {
        this.nextPage = this.parseNextPage(rootNode);
        try (JsonParser parser = this.jsonFactory.createParser(dataNode.toString()); ) {
            if (parser.nextToken() != JsonToken.START_ARRAY) {
                log.error(
                        "Received an invalid response for a paginated API where the data node is"
                            + " not a JSON array.");
                throw new ConnectException(
                        "The response data (i.e. value in JSON responses at"
                            + " `http.response.data.json.pointer`) is not a JSON array. The"
                            + " response data should be of array type when `http.offset.mode` is"
                            + " set to "
                                + (Object) ((Object) HttpOffsetMode.CURSOR_PAGINATION));
            }
            ArrayNode array = (ArrayNode) this.mapper.readValue(parser, ArrayNode.class);
            this.remainingRecords = this.recordCount = array.size();
            log.info("Received paginated response with {} records.", (Object) this.recordCount);
            this.parsePaginatedArray(array, result);
        }
    }

    protected void parsePaginatedArray(
            ArrayNode array, OperationResult<GenericHttpOperationContext> result)
            throws IOException, InterruptedException {
        for (JsonNode arrayElement : array) {
            this.parseJsonNode(arrayElement, result);
        }
    }

    @Override
    protected Map<String, ?> offsetsForValue(
            JsonNode node, SchemaAndValue schemaAndValue, Map<String, ?> previousOffsets) {
        if (this.remainingRecords > 1) {
            return previousOffsets;
        }
        HashMap<String, Object> offset = new HashMap<String, Object>();
        if (this.nextPage != null) {
            offset.put("offset", this.nextPage);
        } else {
            log.info("Processing the last record from the last existing page of results.");
            offset.putAll(previousOffsets);
            offset.put("last_page_record_count", this.recordCount);
        }
        return offset;
    }

    protected void afterEnqueueRecord(SourceRecord record) {
        --this.remainingRecords;
    }

    public String parseNextPage(HttpEntity response) throws IOException {
        try (InputStream stream = response.getContent(); ) {
            JsonNode rootNode;
            try {
                rootNode = this.mapper.readTree(stream);
            } catch (IOException e) {
                throw new ConnectException(
                        "Failed to parse response, the response is not a valid JSON entity.",
                        (Throwable) e);
            }
            String string = this.parseNextPage(rootNode);
            return string;
        }
    }

    public String parseNextPage(JsonNode rootNode) {
        JsonNode nextPageNode = rootNode.at(this.nextPageJsonPointer);
        if (nextPageNode instanceof MissingNode || nextPageNode instanceof NullNode) {
            log.info(
                    "Received a response with null / missing next page pointer - i.e. a last page"
                        + " response");
            return null;
        }
        if (!(nextPageNode instanceof TextNode)) {
            log.error(
                    "Received a response for which `{}` is invalid (Expected an instance of {},"
                        + " found: {})",
                    new Object[] {
                        "http.next.page.json.pointer",
                        TextNode.class.getSimpleName(),
                        nextPageNode.getClass().getSimpleName()
                    });
            throw new ConnectException(
                    "http.next.page.json.pointer points to an invalid value. The pointer should"
                        + " point to a JSON string value.");
        }
        String nextPage = nextPageNode.asText();
        if (nextPage.isEmpty()) {
            log.info(
                    "Received a response with an empty string next page pointer - i.e. a last page"
                        + " response");
            return null;
        }
        return nextPage;
    }

    public String getNextPage() {
        return this.nextPage;
    }
}
