package io.automq.connect.http;

import com.google.common.annotations.VisibleForTesting;

import io.automq.connect.http.config.HttpOffsetMode;
import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.http.operation.GenericHttpOperation;
import io.automq.connect.http.operation.GenericHttpOperationContext;
import io.automq.connect.http.operation.GenericJsonResponseParser;
import io.automq.connect.http.operation.LastPageHttpOperation;
import io.automq.connect.http.operation.LastPageJsonResponseParser;
import io.automq.connect.http.operation.PaginationHttpOperation;
import io.automq.connect.http.operation.PaginationJsonResponseParser;
import io.automq.connect.operations.OperationExecutor;
import io.automq.connect.operations.http.client.HttpClientConfig;
import io.automq.connect.operations.http.client.HttpClientFactory;
import io.automq.connect.operations.rest.RestServiceSourceTask;
import io.automq.connect.utils.Version;
import io.automq.connect.utils.collect.Destination;

import org.apache.http.nio.client.HttpAsyncClient;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class HttpSourceTask
        extends RestServiceSourceTask<
                HttpSourceConnectorConfig, GenericHttpOperationContext, GenericHttpOperation> {
    private static final Logger log = LoggerFactory.getLogger(HttpSourceTask.class);
    public static final String OFFSET_KEY = "offset";
    public static final String OFFSET_LAST_PAGE_RECORD_COUNT = "last_page_record_count";
    public static final String PARTITION_KEY = "entity";
    private HttpSourceConnectorConfig config;
    private final Time clock = Time.SYSTEM;

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }

    @VisibleForTesting
    public HttpSourceTask() {}

    @VisibleForTesting
    HttpSourceTask(OperationExecutor<GenericHttpOperation> executor) {
        this.executor = executor;
    }

    public void start(Map<String, String> settings) {
        this.config = this.createTaskConfig(settings);
        if (this.executor == null) {
            this.executor =
                    OperationExecutor.<GenericHttpOperation>create()
                            .withMaxInFlightOperations(this.config.maxInflightOperations())
                            .withOffsetStorageReader(this.context.offsetStorageReader())
                            .build();
        }
        this.client = new HttpClientFactory((HttpClientConfig) this.config).createClient();
        this.client.start();
        if (this.config.entityNames().isEmpty()) {
            GenericHttpOperation operation = this.createInitialOperation("");
            this.executor.submitOperation(operation);
        } else {
            for (String entity : this.config.entityNames()) {
                GenericHttpOperation operation = this.createInitialOperation(entity);
                this.executor.submitOperation(operation);
            }
        }
    }

    protected HttpSourceConnectorConfig createTaskConfig(Map<String, String> settings) {
        return new HttpSourceConnectorConfig(settings);
    }

    protected GenericHttpOperation createOperation(
            String entityName, Map<String, ?> entityOffset, GenericHttpOperationContext context) {
        if (((HttpSourceConnectorConfig) context.config())
                .getHttpOffsetMode()
                .equals((Object) HttpOffsetMode.CURSOR_PAGINATION)) {
            if (entityOffset.get(OFFSET_LAST_PAGE_RECORD_COUNT) != null) {
                log.info(
                        "Creating initial operation of type {} for entity {}, with offset {}",
                        new Object[] {
                            LastPageHttpOperation.class.getSimpleName(), entityName, entityOffset
                        });
                return new LastPageHttpOperation(
                        context,
                        entityName,
                        entityOffset,
                        new PaginationJsonResponseParser(this.config),
                        new LastPageJsonResponseParser(this.config));
            }
            log.info(
                    "Creating initial operation of type {} for entity {}, with offset {}",
                    new Object[] {
                        PaginationHttpOperation.class.getSimpleName(), entityName, entityOffset
                    });
            return new PaginationHttpOperation(
                    context,
                    entityName,
                    entityOffset,
                    new PaginationJsonResponseParser(this.config),
                    new LastPageJsonResponseParser(this.config));
        }
        log.info(
                "Creating initial operation of type {} for entity {}, with offset {}",
                new Object[] {
                    GenericHttpOperation.class.getSimpleName(), entityName, entityOffset
                });
        return new GenericHttpOperation(
                context, entityName, entityOffset, new GenericJsonResponseParser(this.config));
    }

    protected GenericHttpOperationContext createOperationContext(
            HttpSourceConnectorConfig config,
            String entityName,
            Map<String, ?> entityPartition,
            Destination<SourceRecord> destination,
            HttpAsyncClient client,
            Time clock) {
        return new GenericHttpOperationContext(
                config, entityName, entityPartition, destination, client, clock);
    }

    private GenericHttpOperation createInitialOperation(String entityName) {
        Map<String, String> sourcePartition = Collections.singletonMap(PARTITION_KEY, entityName);
        GenericHttpOperationContext operationContext =
                this.createOperationContext(
                        this.config,
                        entityName,
                        sourcePartition,
                        this.executor.destination(),
                        this.client,
                        this.clock);
        Map<String, Object> offset = this.context.offsetStorageReader().offset(sourcePartition);
        if (offset == null) {
            offset = new HashMap<String, Object>();
            offset.put(
                    OFFSET_KEY,
                    ((HttpSourceConnectorConfig) operationContext.config()).getHttpInitialOffset());
        }
        return this.createOperation(entityName, offset, operationContext);
    }
}
