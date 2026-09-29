package io.automq.connect.azure.storage;

import io.automq.common.utils.SystemTime;
import io.automq.common.utils.Time;
import io.automq.connect.azure.storage.errors.AzureFileExistsException;
import io.confluent.connect.storage.StorageFactory;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.partitioner.Partitioner;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

public abstract class AzureStorageSinkTask<C extends AzureStorageSinkConnectorConfig> extends SinkTask {
    private static Logger log = LoggerFactory.getLogger(AzureStorageSinkTask.class);
    private AzureStorage<C, ?> storage;
    protected C config;
    private Format<AzureStorageSinkConnectorConfig, String> format;
    protected final Map<TopicPartition, TopicPartitionWriter> topicPartitionWriters =
            new HashMap<TopicPartition, TopicPartitionWriter>();
    private Partitioner<?> partitioner;
    private RecordWriterProvider<AzureStorageSinkConnectorConfig> writerProvider;
    private final Time time;

    public AzureStorageSinkTask() {
        this.time = new SystemTime();
    }

    protected AzureStorageSinkTask(
            C config,
            SinkTaskContext context,
            AzureStorage<C, ?> storage,
            Partitioner<?> partitioner,
            Format<AzureStorageSinkConnectorConfig, String> format,
            Time time) {
        this.config = config;
        this.context = context;
        this.storage = storage;
        this.partitioner = partitioner;
        this.format = format;
        this.time = time;
        this.writerProvider = format.getRecordWriterProvider();
        this.open(context.assignment());
    }

    protected abstract C createConfig(Map<String, String> var1);

    @SuppressWarnings({"rawtypes", "unchecked"})
    public void start(Map<String, String> settings) {
        this.config = this.createConfig(settings);
        log.info(
                "Starting SinkTask for {}",
                (Object) ((AzureStorageSinkConnectorConfig) this.config).name());
        log.info(
                "Starting AzureStorage with storageClass={} and url={}",
                (Object) ((AzureStorageSinkConnectorConfig) this.config).storageClass(),
                (Object) ((AzureStorageSinkConnectorConfig) this.config).storeUrl());
        try {
            if (this.storage != null) {
                this.storage.close();
            }
            this.storage =
                    (AzureStorage<C, ?>)
                            StorageFactory.createStorage(
                                    (Class) this.config.storageClass(),
                                    (Class) this.config.getClass(),
                                    this.config,
                                    this.config.storeUrl());
            this.writerProvider = this.createFormat().getRecordWriterProvider();
            this.partitioner = this.newPartitioner();
            this.open(this.context.assignment());
        } catch (IllegalAccessException
                | InstantiationException
                | NoSuchMethodException
                | InvocationTargetException e) {
            throw new ConnectException(
                    String.format(
                            "Reflection exception when instantiating format '%s' and partitioner"
                                    + " '%s'",
                            ((AzureStorageSinkConnectorConfig) this.config).formatClass(),
                            ((AzureStorageSinkConnectorConfig) this.config).partitionerClass()),
                    (Throwable) e);
        } catch (Exception e) {
            throw new ConnectException("Failed to start task.", (Throwable) e);
        }
        log.info(
                "Started Azure Storage connector task with assigned partitions: {}",
                (Object) this.topicPartitionWriters.keySet());
    }

    public void open(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            this.topicPartitionWriters.put(tp, this.newTopicPartitionWriter(tp));
        }
    }

    public void put(Collection<SinkRecord> records) {
        for (SinkRecord record : records) {
            if (this.skipOnNullValue(record)) continue;
            TopicPartition tp =
                    new TopicPartition(record.topic(), record.kafkaPartition().intValue());
            TopicPartitionWriter topicPartitionWriter = this.getTopicPartitionWriterOrThrow(tp);
            topicPartitionWriter.buffer(record);
            log.trace(
                    "TopicPartition: {} - TopicPartitionWriter: {}",
                    (Object) tp,
                    (Object) topicPartitionWriter);
        }
        log.debug("Read {} records from Kafka", (Object) records.size());
        for (TopicPartition tp : this.topicPartitionWriters.keySet()) {
            TopicPartitionWriter writer = this.topicPartitionWriters.get(tp);
            try {
                writer.write();
            } catch (RetriableException e) {
                log.error(
                        "Exception occurred for topic partition: topic={}, partition={}, current"
                                + " offset={}",
                        tp.topic(),
                        tp.partition(),
                        writer.getCurrentOffset());
                if (e instanceof AzureFileExistsException) {
                    log.debug(
                            "File already exists for topic partition {}", (Object) tp, (Object) e);
                } else {
                    log.error("Exception on topic partition {}", (Object) tp, (Object) e);
                }
                Long currentStartOffset = writer.currentStartOffset();
                if (currentStartOffset != null) {
                    this.context.offset(tp, currentStartOffset.longValue());
                }
                this.context.timeout(
                        ((AzureStorageSinkConnectorConfig) this.config).retryBackOff());
                writer = this.newTopicPartitionWriter(tp);
                writer.failureTime(this.time.milliseconds());
                this.topicPartitionWriters.put(tp, writer);
            }
        }
    }

    public Map<TopicPartition, OffsetAndMetadata> preCommit(
            Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        HashMap<TopicPartition, OffsetAndMetadata> offsetsToCommit =
                new HashMap<TopicPartition, OffsetAndMetadata>();
        for (TopicPartition tp : this.topicPartitionWriters.keySet()) {
            Long offset = this.topicPartitionWriters.get(tp).getOffsetToCommitAndReset();
            if (offset == null) continue;
            log.trace(
                    "Forwarding to framework request to commit offset: {} for {}",
                    (Object) offset,
                    (Object) tp);
            offsetsToCommit.put(tp, new OffsetAndMetadata(offset.longValue()));
        }
        return offsetsToCommit;
    }

    public void close(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            TopicPartitionWriter writer = this.topicPartitionWriters.remove(tp);
            if (writer == null) continue;
            try {
                writer.close();
            } catch (ConnectException e) {
                log.error("Error closing writer for {}.", (Object) tp, (Object) e);
            }
        }
    }

    public void stop() {
        if (this.config != null) {
            log.info(
                    "Stopping AzureStorageSinkTask for {}",
                    (Object) ((AzureStorageSinkConnectorConfig) this.config).name());
        } else {
            log.info("Stopping AzureStorageSinkTask that never completed start()");
        }
        try {
            if (this.storage != null) {
                this.storage.close();
            }
        } catch (Exception e) {
            throw new ConnectException((Throwable) e);
        }
    }

    public TopicPartitionWriter getTopicPartitionWriter(TopicPartition tp) {
        return this.topicPartitionWriters.get(tp);
    }

    private Format<AzureStorageSinkConnectorConfig, String> createFormat()
            throws IllegalAccessException,
            InstantiationException,
            InvocationTargetException,
            NoSuchMethodException {
        return ((AzureStorageSinkConnectorConfig) this.config)
                .formatClass()
                .getConstructor(AzureStorage.class)
                .newInstance(this.storage);
    }

    private Partitioner<?> newPartitioner() throws ReflectiveOperationException {
        Class<? extends Partitioner<?>> partitionerClass = this.config.partitionerClass();
        Partitioner<?> partitioner = partitionerClass.getDeclaredConstructor().newInstance();
        HashMap<String, Object> plainValues =
                new HashMap<String, Object>(
                        ((AzureStorageSinkConnectorConfig) this.config).plainValues());
        Map<String, ?> originals = this.config.originals();
        for (Map.Entry<String, ?> originalEntrySet : originals.entrySet()) {
            String originalKey = originalEntrySet.getKey();
            if (plainValues.containsKey(originalKey)) continue;
            plainValues.put(originalKey, originals.get(originalKey));
        }
        partitioner.configure(plainValues);
        return partitioner;
    }

    private TopicPartitionWriter newTopicPartitionWriter(TopicPartition tp) {
        return new TopicPartitionWriter(
                tp,
                this.writerProvider,
                this.partitioner,
                (AzureStorageSinkConnectorConfig) this.config,
                this.context,
                this.time,
                (AzureStorage<AzureStorageSinkConnectorConfig, ?>) this.storage);
    }

    private TopicPartitionWriter getTopicPartitionWriterOrThrow(TopicPartition tp)
            throws ConnectException {
        TopicPartitionWriter writer = this.topicPartitionWriters.get(tp);
        if (writer == null) {
            String errorMsg =
                    String.format(
                            "No writer found for topic partition %s. The record's topic-partition"
                                    + " does not match any assigned partitions. Assigned partitions:"
                                    + " %s",
                            tp, this.topicPartitionWriters.keySet());
            log.error(errorMsg);
            throw new ConnectException(errorMsg);
        }
        return writer;
    }

    private boolean skipOnNullValue(SinkRecord record) {
        if (record.value() == null) {
            if (((AzureStorageSinkConnectorConfig) this.config).behaviorOnNullValue()
                    == AzureStorageSinkConnectorConfig.BehaviorOnNullValues.IGNORE) {
                log.debug(
                        "Null valued record from topic '{}', partition {} and offset {} was"
                                + " skipped.",
                        record.topic(),
                        record.kafkaPartition(),
                        record.kafkaOffset());
                return true;
            }
            throw new ConnectException(
                    String.format(
                            "Null valued records are not writeable with current '%s' settings.",
                            "behavior.on.null.values"));
        }
        return false;
    }
}
