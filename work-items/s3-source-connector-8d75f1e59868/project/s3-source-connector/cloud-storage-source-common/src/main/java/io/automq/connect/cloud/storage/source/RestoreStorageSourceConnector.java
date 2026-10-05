package io.automq.connect.cloud.storage.source;

import io.automq.connect.cloud.storage.source.util.PartitionCheckingTask;
import io.automq.connect.storage.partitioner.Partitioner;

import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.source.SourceConnectorContext;
import org.apache.kafka.connect.util.ConnectorUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class RestoreStorageSourceConnector<C extends StorageSourceConnectorConfig>
    implements StorageSourceConnector {
    private static Logger log = LoggerFactory.getLogger(RestoreStorageSourceConnector.class);
    private static final int MAX_TIMEOUT = (int) TimeUnit.SECONDS.toMillis(10L);
    private AtomicBoolean isConnectorRunning;
    protected C config;
    protected SourceConnectorContext context;
    private Partitioner partitioner;
    private ScheduledExecutorService executor;
    protected SourceStorage storage;

    public RestoreStorageSourceConnector() {
    }

    protected RestoreStorageSourceConnector(SourceStorage storage) {
        this.storage = storage;
    }

    protected abstract C createConfig(Map<String, String> var1);

    protected abstract SourceStorage createStorage();

    @Override
    public void initialize(SourceConnectorContext ctx) {
        this.context = ctx;
    }

    @Override
    public void initialize(SourceConnectorContext ctx, List<Map<String, String>> taskConfigs) {
        this.context = ctx;
    }

    @Override
    public SourceConnectorContext context() {
        return this.context;
    }

    @Override
    public void start(Map<String, String> map) {
        log.info("Starting storage source connector");
        this.config = this.createConfig(map);
        this.storage = this.createStorage();
        this.doStart();
    }

    public void doStart() {
        this.partitioner =
            ((StorageSourceConnectorConfig) ((Object) this.config))
                                                                   .getPartitioner(this.storage);
        this.partitioner.getPartitions();
        this.isConnectorRunning = new AtomicBoolean(true);
        PartitionCheckingTask partitionCheckingTask =
            new PartitionCheckingTask(
                this.partitioner, (ConnectorContext) this.context, this.isConnectorRunning);
        this.executor = Executors.newSingleThreadScheduledExecutor();
        this.executor.scheduleAtFixedRate(
            partitionCheckingTask,
            1000L,
            ((StorageSourceConnectorConfig) ((Object) this.config)).getPollInterval(),
            TimeUnit.MILLISECONDS);
    }

    public void setConfig(C config) {
        this.config = config;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        ArrayList<String> folders = new ArrayList<String>(this.partitioner.getPartitions());
        if (folders.isEmpty()) {
            log.warn("Did not find any available partitions to read from.");
            return Collections.emptyList();
        }
        List<List<String>> groups =
            ConnectorUtils.groupPartitions(folders, Math.min(maxTasks, folders.size()));
        ArrayList<Map<String, String>> configs = new ArrayList<Map<String, String>>(groups.size());
        for (List<String> group : groups) {
            HashMap<String, String> taskProps =
                new HashMap<String, String>(this.config.originalsStrings());
            taskProps.put("folders", String.join(",", group));
            configs.add(taskProps);
        }
        return configs;
    }

    @Override
    public void stop() {
        log.info("Shutting down source connector.");
        if (Objects.nonNull(this.isConnectorRunning)) {
            this.isConnectorRunning.set(false);
        }
        if (Objects.nonNull(this.executor)) {
            log.info("Stopping partition monitoring thread");
            try {
                this.executor.shutdownNow();
                this.executor.awaitTermination(MAX_TIMEOUT, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                log.error("Was interrupted during shutdown.", (Throwable) e);
            }
        }
        if (Objects.nonNull(this.storage)) {
            this.storage.close();
        }
    }
}
