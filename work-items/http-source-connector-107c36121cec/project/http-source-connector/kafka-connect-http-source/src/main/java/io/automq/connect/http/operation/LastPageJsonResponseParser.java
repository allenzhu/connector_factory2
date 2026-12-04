package io.automq.connect.http.operation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.OperationResult;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Iterator;

public class LastPageJsonResponseParser extends PaginationJsonResponseParser {
    private static final Logger log = LoggerFactory.getLogger(LastPageJsonResponseParser.class);

    public LastPageJsonResponseParser(HttpSourceConnectorConfig config) {
        super(config);
    }

    @Override
    protected void parsePaginatedArray(
            ArrayNode array, OperationResult<GenericHttpOperationContext> result)
            throws IOException, InterruptedException {
        Integer recordReadCount = 0;
        if (result.offsetFromLastRecord().containsKey("last_page_record_count")) {
            recordReadCount = (Integer) result.offsetFromLastRecord().get("last_page_record_count");
        }
        if (array.size() > recordReadCount) {
            log.info(
                    "Found new records on the last page, parsing {} new records",
                    (Object) (array.size() - recordReadCount));
            Iterator it = array.iterator();
            for (int i = 0; i < recordReadCount; ++i) {
                it.next();
            }
            this.remainingRecords = array.size() - recordReadCount;
            while (it.hasNext()) {
                this.parseJsonNode((JsonNode) it.next(), result);
            }
        }
    }
}
