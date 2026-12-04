package io.automq.connect.http.operation;

import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.Operation;
import io.automq.connect.operations.OperationResult;

import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpRequestBase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class LastPageHttpOperation extends PaginationHttpOperation {
    private static final Logger log = LoggerFactory.getLogger(LastPageHttpOperation.class);

    public LastPageHttpOperation(
            GenericHttpOperationContext context,
            String entityName,
            Map<String, ?> offset,
            PaginationJsonResponseParser paginationJsonResponseParser,
            LastPageJsonResponseParser lastPageJsonResponseParser) {
        super(
                context,
                entityName,
                offset,
                paginationJsonResponseParser,
                lastPageJsonResponseParser);
    }

    @Override
    protected void handleSuccessfulResponse(HttpRequestBase request, HttpEntity response)
            throws IOException, InterruptedException {
        this.lastPageJsonResponseParser.parseResponse(
                request, response, (OperationResult<GenericHttpOperationContext>) this.result());
        this.nextPage = this.lastPageJsonResponseParser.getNextPage();
        if (this.nextPage != null) {
            log.info("Found a new page of records.");
        } else {
            log.info("No new page of records, will continue polling the current last page.");
        }
    }

    @Override
    protected void createNextOperations(
            Map<String, ?> offsets, List<Operation<GenericHttpOperationContext>> operations) {
        if (offsets == null) {
            HashMap initialOffset = new HashMap();
            initialOffset.put(
                    "offset",
                    ((HttpSourceConnectorConfig)
                                    ((GenericHttpOperationContext) this.context).config())
                            .getHttpInitialOffset());
            offsets = initialOffset;
        }
        if (this.nextPage != null) {
            HashMap<String, String> nextOffset = new HashMap<String, String>();
            nextOffset.put("offset", this.nextPage);
            operations.add(
                    (Operation<GenericHttpOperationContext>)
                            new PaginationHttpOperation(
                                            (GenericHttpOperationContext) this.context,
                                            this.name,
                                            nextOffset,
                                            this.paginationJsonResponseParser,
                                            this.lastPageJsonResponseParser)
                                    .setDelay(
                                            ((HttpSourceConnectorConfig)
                                                            ((GenericHttpOperationContext)
                                                                            this.context)
                                                                    .config())
                                                    .requestInterval()));
        } else {
            operations.add(
                    (Operation<GenericHttpOperationContext>)
                            new LastPageHttpOperation(
                                            (GenericHttpOperationContext) this.context,
                                            this.name,
                                            offsets,
                                            this.paginationJsonResponseParser,
                                            this.lastPageJsonResponseParser)
                                    .setDelay(
                                            ((HttpSourceConnectorConfig)
                                                            ((GenericHttpOperationContext)
                                                                            this.context)
                                                                    .config())
                                                    .requestInterval()));
        }
    }
}
