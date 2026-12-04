package io.automq.connect.http.operation;

import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.Operation;
import io.automq.connect.operations.OperationResult;
import io.automq.connect.operations.http.operation.HttpResponseParser;

import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpRequestBase;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PaginationHttpOperation extends GenericHttpOperation {
    protected String nextPage;
    protected final PaginationJsonResponseParser paginationJsonResponseParser;
    protected final LastPageJsonResponseParser lastPageJsonResponseParser;

    public PaginationHttpOperation(
            GenericHttpOperationContext context,
            String entityName,
            Map<String, ?> offset,
            PaginationJsonResponseParser paginationJsonResponseParser,
            LastPageJsonResponseParser lastPageJsonResponseParser) {
        super(context, entityName, offset, null);
        this.paginationJsonResponseParser = paginationJsonResponseParser;
        this.registerResponseParsers(new HttpResponseParser[] {paginationJsonResponseParser});
        this.lastPageJsonResponseParser = lastPageJsonResponseParser;
    }

    @Override
    protected void handleSuccessfulResponse(HttpRequestBase request, HttpEntity response)
            throws IOException, InterruptedException {
        this.paginationJsonResponseParser.parseResponse(
                request, response, (OperationResult<GenericHttpOperationContext>) this.result());
        this.nextPage = this.paginationJsonResponseParser.getNextPage();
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
        if (this.nextPage == null) {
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
        } else {
            operations.add(
                    (Operation<GenericHttpOperationContext>)
                            new PaginationHttpOperation(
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
