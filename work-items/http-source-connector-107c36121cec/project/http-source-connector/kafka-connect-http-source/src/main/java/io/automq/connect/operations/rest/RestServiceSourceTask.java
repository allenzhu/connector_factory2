package io.automq.connect.operations.rest;

import io.automq.connect.operations.OperationExecutor;
import io.automq.connect.operations.SimpleOperationExecutorListener;
import io.automq.connect.operations.http.client.HttpClientFactory;
import io.automq.connect.operations.http.operation.HttpOperation;
import io.automq.connect.operations.http.operation.HttpOperationContext;
import io.automq.connect.utils.collect.Destination;

import org.apache.http.impl.nio.client.CloseableHttpAsyncClient;
import org.apache.http.nio.client.HttpAsyncClient;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public abstract class RestServiceSourceTask<
                ConfigT extends RestServiceSourceConnectorConfig,
                ContextT extends HttpOperationContext<ConfigT>,
                OperationT extends HttpOperation<ContextT>>
        extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(RestServiceSourceTask.class);
    private static final String ENTITY_PARTITION_KEY = "name";
    private ConfigT config;
    protected OperationExecutor<OperationT> executor;
    private List<String> entityNames;
    protected CloseableHttpAsyncClient client;
    private final Time clock = Time.SYSTEM;
    private SimpleOperationExecutorListener<OperationT> executorListener;

    public void start(Map<String, String> settings) {
        this.config = this.createTaskConfig(settings);
        this.entityNames = this.config.entityNames();
        this.executorListener = new SimpleOperationExecutorListener<OperationT>();
        OffsetStorageReader offsetReader = this.context.offsetStorageReader();
        this.executor =
                OperationExecutor.<OperationT>create()
                        .withMaxBatchSize(this.config.maxBatchSize())
                        .withMaxInFlightOperations(this.config.maxInflightOperations())
                        .withMaxPollInterval(this.config.maxPollInterval())
                        .withRequestInterval(this.config.requestInterval())
                        .withListener(this.executorListener)
                        .withPriorityFunction(this.config.operationPrioritization())
                        .withOffsetStorageReader(offsetReader)
                        .build();
        this.client = new HttpClientFactory(this.config).createClient();
        this.client.start();
        for (String entityName : this.entityNames) {
            Map<String, ?> entityPartition = this.createPartitionFor(entityName);
            Map<String, Object> entityOffset = offsetReader.offset(entityPartition);
            ContextT operationContext =
                    this.createOperationContext(
                            this.config,
                            entityName,
                            entityPartition,
                            this.executor.destination(),
                            this.client,
                            this.clock());
            OperationT initialOperation =
                    this.createOperation(entityName, entityOffset, operationContext);
            this.executor.submitOperation(initialOperation);
        }
    }

    public List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> result = this.executor.pollForRecords();
        if (Objects.isNull(result) || result.isEmpty()) {
            log.debug("Returning null records");
            return null;
        }
        log.debug("Returning {} records", (Object) result.size());
        return result;
    }

    /*
     * WARNING - Removed try catching itself - possible behaviour change.
     */
    public void stop() {
        log.debug("Stopping task and cancelling any currently running operations");
        try {
            if (this.executor != null) {
                this.executor.stop();
            }
        } finally {
            this.executor = null;
            if (this.client != null) {
                try {
                    this.client.close();
                } catch (IOException e) {
                    log.error(
                            "Unable to close the HTTP async client when this task was stopped: {}",
                            e.getMessage(),
                            e);
                } finally {
                    this.client = null;
                }
            }
        }
    }

    protected Time clock() {
        return this.clock;
    }

    protected boolean isRunning() {
        return this.executor.isRunning();
    }

    protected ConfigT taskConfig() {
        return this.config;
    }

    protected List<String> entityNames() {
        return this.entityNames;
    }

    protected abstract ConfigT createTaskConfig(Map<String, String> var1);

    protected abstract OperationT createOperation(String var1, Map<String, ?> var2, ContextT var3);

    protected abstract ContextT createOperationContext(
            ConfigT var1,
            String var2,
            Map<String, ?> var3,
            Destination<SourceRecord> var4,
            HttpAsyncClient var5,
            Time var6);

    protected SimpleOperationExecutorListener<OperationT> executorListener() {
        return this.executorListener;
    }

    private Map<String, ?> createPartitionFor(String entityName) {
        return Collections.singletonMap(ENTITY_PARTITION_KEY, entityName);
    }
}
