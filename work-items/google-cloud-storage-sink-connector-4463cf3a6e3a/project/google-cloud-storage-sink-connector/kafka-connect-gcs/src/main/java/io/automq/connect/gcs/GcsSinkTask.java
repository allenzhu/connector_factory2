package io.automq.connect.gcs;

import io.automq.common.utils.SystemTime;
import io.automq.common.utils.Time;
import io.automq.connect.gcs.storage.GcsStorage;
import io.automq.connect.gcs.util.Version;
import io.confluent.connect.storage.StorageFactory;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.partitioner.Partitioner;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GcsSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(GcsSinkTask.class);
    private static final long DIAGNOSTIC_LOG_INTERVAL_MS = 300000L;
    private static final long MEMORY_WARN_THRESHOLD_GB = 3L;
    private GcsSinkConnectorConfig connectorConfig;
    private String url;
    private long timeoutMs;
    private GcsStorage storage;
    private final Map<TopicPartition, TopicPartitionWriter> topicPartitionWriters =
        new HashMap<TopicPartition, TopicPartitionWriter>();
    private Partitioner<?> partitioner;
    private Format<GcsSinkConnectorConfig, String> format;
    private RecordWriterProvider<GcsSinkConnectorConfig> writerProvider;
    private final Time time;
    private ErrantRecordReporter reporter;
    private long lastDiagnosticLogTime = 0L;

    public GcsSinkTask() {
        this.time = new SystemTime();
    }

    GcsSinkTask(GcsSinkConnectorConfig connectorConfig, SinkTaskContext context, GcsStorage storage,
        Partitioner<?> partitioner, Format<GcsSinkConnectorConfig, String> format, Time time) throws Exception {
        this.connectorConfig = connectorConfig;
        this.context = context;
        this.storage = storage;
        this.partitioner = partitioner;
        this.format = format;
        this.time = time;
        this.url = connectorConfig.getString("store.url");
        this.writerProvider = this.format.getRecordWriterProvider();
        this.open(context.assignment());
        log.info("Started GCS connector task with assigned partitions {}", this.topicPartitionWriters.keySet());
    }

    public void start(Map<String, String> props) {
        try {
            this.connectorConfig = new GcsSinkConnectorConfig(props);
            this.url = this.connectorConfig.getString("store.url");
            this.timeoutMs = this.connectorConfig.getLong("retry.backoff.ms");
            Class storageClass = this.connectorConfig.getClass("storage.class");
            this.storage = (GcsStorage)StorageFactory.createStorage(
                storageClass, GcsSinkConnectorConfig.class, this.connectorConfig, this.url);
            if (!this.storage.bucketExists()) {
                throw new ConnectException("Non-existent GCS bucket: " + this.connectorConfig.getBucketName());
            }
            this.writerProvider = this.newFormat().getRecordWriterProvider();
            this.partitioner = this.newPartitioner(this.connectorConfig);
            this.open(this.context.assignment());
            try {
                this.reporter = this.context.errantRecordReporter();
                if (this.reporter == null) {
                    log.info("Errant record reporter not configured.");
                }
            } catch (NoClassDefFoundError | NoSuchMethodError | UnsupportedOperationException e) {
                log.warn("Apache Kafka versions prior to 2.6 do not support the errant record reporter.");
            }
            log.info("Started GCS connector task with assigned partitions: {}", this.topicPartitionWriters.keySet());
        } catch (ClassNotFoundException | IllegalAccessException | InstantiationException | NoSuchMethodException
            | InvocationTargetException e) {
            throw new ConnectException("Reflection exception: ", (Throwable)e);
        }
    }

    public String version() {
        return Version.getVersion();
    }

    public void open(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            this.topicPartitionWriters.put(tp, this.newTopicPartitionWriter(tp));
        }
    }

    private Format<GcsSinkConnectorConfig, String> newFormat()
        throws ClassNotFoundException,
        IllegalAccessException,
        InstantiationException,
        InvocationTargetException,
        NoSuchMethodException {
        Class formatClass = this.connectorConfig.getClass("format.class");
        return (Format)formatClass.getConstructor(GcsStorage.class).newInstance(this.storage);
    }

    private Partitioner<?> newPartitioner(GcsSinkConnectorConfig config)
        throws ClassNotFoundException, IllegalAccessException, InstantiationException {
        Class partitionerClass = config.getClass("partitioner.class");
        Partitioner partitioner = (Partitioner)partitionerClass.newInstance();
        HashMap plainValues = new HashMap(config.plainValues());
        Map<String, Object> originals = config.originals();
        for (String originalKey : originals.keySet()) {
            if (plainValues.containsKey(originalKey))
                continue;
            plainValues.put(originalKey, originals.get(originalKey));
        }
        partitioner.configure(plainValues);
        return partitioner;
    }

    public void put(Collection<SinkRecord> records) throws ConnectException {
        long putStartTime = this.time.milliseconds();
        for (SinkRecord record : records) {
            String topic = record.topic();
            int partition = record.kafkaPartition();
            TopicPartition tp = new TopicPartition(topic, partition);
            if (this.maybeSkipOnNullValue(record)) {
                if (this.reporter == null)
                    continue;
                this.reporter.report(record, (Throwable)new DataException("Cannot write null value record."));
                continue;
            }
            TopicPartitionWriter writer = this.getTopicPartitionWriterOrThrow(tp);
            writer.buffer(record);
        }
        if (log.isDebugEnabled()) {
            log.debug("Read {} records from Kafka", (Object)records.size());
        }
        ArrayList<TopicPartition> shuffledList = new ArrayList<TopicPartition>(this.topicPartitionWriters.keySet());
        Collections.shuffle(shuffledList);
        for (TopicPartition tp : shuffledList) {
            TopicPartitionWriter writer = this.topicPartitionWriters.get(tp);
            try {
                writer.setWriteDeadline(putStartTime);
                writer.write();
            } catch (RetriableException e) {
                log.error("Exception on topic partition {}", tp, e);
                Long currentStartOffset = writer.currentStartOffset();
                if (currentStartOffset != null) {
                    this.context.offset(tp, currentStartOffset.longValue());
                }
                this.context.timeout(this.timeoutMs);
                writer = this.newTopicPartitionWriter(tp);
                writer.failureTime(this.time.milliseconds());
                this.topicPartitionWriters.put(tp, writer);
            }
        }
        this.logDiagnosticWarnIfNeeded(this.time.milliseconds());
    }

    private void logDiagnosticWarnIfNeeded(long now) {
        if (now - this.lastDiagnosticLogTime >= 300000L) {
            long totalBufferMemoryBytes = 0L;
            int totalPartitions = this.topicPartitionWriters.size();
            for (TopicPartitionWriter writer : this.topicPartitionWriters.values()) {
                totalBufferMemoryBytes += writer.getBufferMemoryBytes();
            }
            double totalBufferMemoryGB = (double)totalBufferMemoryBytes / 1.073741824E9;
            if (totalBufferMemoryGB >= 3.0) {
                log.warn("HIGH MEMORY USAGE - Total Buffer Memory: {} GB across {} topic partitions",
                    (Object)String.format("%.2f", totalBufferMemoryGB), (Object)totalPartitions);
            }
            this.lastDiagnosticLogTime = now;
        }
    }

    private TopicPartitionWriter getTopicPartitionWriterOrThrow(TopicPartition tp) throws ConnectException {
        TopicPartitionWriter writer = this.topicPartitionWriters.get(tp);
        if (writer == null) {
            String errorMsg =
                String.format("No writer found for topic partition %s. The record's topic-partition does not match"
                    + " any assigned partitions. Assigned partitions: %s",
                    tp,
                    this.topicPartitionWriters.keySet());
            log.error(errorMsg);
            throw new ConnectException(errorMsg);
        }
        return writer;
    }

    private boolean maybeSkipOnNullValue(SinkRecord record) {
        if (record.value() == null) {
            if (this.connectorConfig.nullValueBehavior() == GcsSinkConnectorConfig.BehaviorOnNullValues.IGNORE) {
                log.debug("Null valued record from topic '{}', partition {} and offset {} was skipped.",
                    new Object[]{record.topic(), record.kafkaPartition(), record.kafkaOffset()});
                return true;
            }
            throw new DataException(
                "Null valued records are not writeable with current 'behavior.on.null.values' settings.");
        }
        return false;
    }

    public void flush(Map<TopicPartition, OffsetAndMetadata> offsets) {
    }

    public Map<TopicPartition, OffsetAndMetadata> preCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        HashMap<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (TopicPartition tp : this.topicPartitionWriters.keySet()) {
            Long offset = this.topicPartitionWriters.get(tp).getOffsetToCommitAndReset();
            if (offset == null)
                continue;
            log.trace("Forwarding to framework request to commit offset: {} for {}", (Object)offset, (Object)tp);
            offsetsToCommit.put(tp, new OffsetAndMetadata(offset.longValue()));
        }
        return offsetsToCommit;
    }

    public void close(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            TopicPartitionWriter writer = this.topicPartitionWriters.remove(tp);
            if (writer == null)
                continue;
            try {
                writer.close();
            } catch (ConnectException e) {
                log.error("Error closing writer for {}", tp, e);
            }
        }
    }

    public void stop() {
        try {
            if (this.storage != null) {
                this.storage.close();
            }
        } catch (Exception e) {
            throw new ConnectException((Throwable)e);
        }
    }

    TopicPartitionWriter getTopicPartitionWriter(TopicPartition tp) {
        return this.topicPartitionWriters.get(tp);
    }

    private TopicPartitionWriter newTopicPartitionWriter(TopicPartition tp) {
        return new TopicPartitionWriter(
            tp, this.storage, this.writerProvider, this.partitioner, this.connectorConfig, this.context, this.time);
    }

    Format<GcsSinkConnectorConfig, String> getFormat() {
        return this.format;
    }
}
