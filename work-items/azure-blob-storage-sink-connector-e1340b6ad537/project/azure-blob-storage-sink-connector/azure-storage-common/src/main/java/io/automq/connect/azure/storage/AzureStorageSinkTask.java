package io.automq.connect.azure.storage;

import io.automq.common.utils.SystemTime;
import io.automq.common.utils.Time;
import io.automq.connect.azure.storage.errors.AzureFileExistsException;
import io.confluent.connect.storage.StorageFactory;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.partitioner.Partitioner;
import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AzureStorageSinkTask<C extends AzureStorageSinkConnectorConfig> extends SinkTask {
    private static Logger log = LoggerFactory.getLogger(AzureStorageSinkTask.class);
    private AzureStorage<C, ?> storage;
    protected C config;
    private Format<AzureStorageSinkConnectorConfig, String> format;
    protected final Map<TopicPartition, TopicPartitionWriter> topicPartitionWriters = new HashMap<>();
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
        Time time
    ) {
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

    public void start(Map<String, String> settings) {
        this.config = this.createConfig(settings);
        log.info("Starting SinkTask for {}", this.config.name());
        log.info(
            "Starting AzureStorage with storageClass={} and url={}", this.config.storageClass(), this.config.storeUrl()
        );

        try {
            if (this.storage != null) {
                this.storage.close();
            }

            this.storage = (AzureStorage<C, ?>)StorageFactory.createStorage(
                (Class)this.config.storageClass(),
                (Class)this.config.getClass(),
                this.config,
                this.config.storeUrl()
            );
            this.writerProvider = this.createFormat().getRecordWriterProvider();
            this.partitioner = this.newPartitioner();
            this.open(this.context.assignment());
        } catch (IllegalAccessException | InstantiationException | InvocationTargetException |
            NoSuchMethodException e) {
            throw new ConnectException(
                String.format(
                    "Reflection exception when instantiating format '%s' and partitioner '%s'",
                    this.config.formatClass(),
                    this.config.partitionerClass()
                ),
                e
            );
        } catch (Exception e) {
            throw new ConnectException("Failed to start task.", e);
        }

        log.info(
            "Started Azure Storage connector task with assigned partitions: {}", this.topicPartitionWriters.keySet()
        );
    }

    public void open(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            this.topicPartitionWriters.put(tp, this.newTopicPartitionWriter(tp));
        }
    }

    public void put(Collection<SinkRecord> records) {
        for (SinkRecord record : records) {
            if (!this.skipOnNullValue(record)) {
                TopicPartition tp = new TopicPartition(record.topic(), record.kafkaPartition());
                TopicPartitionWriter topicPartitionWriter = this.getTopicPartitionWriterOrThrow(tp);
                topicPartitionWriter.buffer(record);
                log.trace("TopicPartition: {} - TopicPartitionWriter: {}", tp, topicPartitionWriter);
            }
        }

        log.debug("Read {} records from Kafka", records.size());

        for (TopicPartition tp : this.topicPartitionWriters.keySet()) {
            TopicPartitionWriter writer = this.topicPartitionWriters.get(tp);

            try {
                writer.write();
            } catch (RetriableException e) {
                log.error(
                    "Exception occurred for topic partition: topic={}, partition={}, current offset={}",
                    tp.topic(),
                    tp.partition(),
                    writer.getCurrentOffset(),
                    e
                );
                if (e instanceof AzureFileExistsException) {
                    log.debug("File already exists for topic partition {}", tp, e);
                } else {
                    log.error("Exception on topic partition {}", tp, e);
                }

                Long currentStartOffset = writer.currentStartOffset();
                if (currentStartOffset != null) {
                    this.context.offset(tp, currentStartOffset);
                }

                this.context.timeout(this.config.retryBackOff());
                writer = this.newTopicPartitionWriter(tp);
                writer.failureTime(this.time.milliseconds());
                this.topicPartitionWriters.put(tp, writer);
            }
        }
    }

    public Map<TopicPartition, OffsetAndMetadata> preCommit(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();

        for (TopicPartition tp : this.topicPartitionWriters.keySet()) {
            Long offset = this.topicPartitionWriters.get(tp).getOffsetToCommitAndReset();
            if (offset != null) {
                log.trace("Forwarding to framework request to commit offset: {} for {}", offset, tp);
                offsetsToCommit.put(tp, new OffsetAndMetadata(offset));
            }
        }

        return offsetsToCommit;
    }

    public void close(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            TopicPartitionWriter writer = this.topicPartitionWriters.remove(tp);
            if (writer != null) {
                try {
                    writer.close();
                } catch (ConnectException e) {
                    log.error("Error closing writer for {}.", tp, e);
                }
            }
        }
    }

    public void stop() {
        if (this.config != null) {
            log.info("Stopping AzureStorageSinkTask for {}", this.config.name());
        } else {
            log.info("Stopping AzureStorageSinkTask that never completed start()");
        }

        try {
            if (this.storage != null) {
                this.storage.close();
            }
        } catch (Exception e) {
            throw new ConnectException(e);
        }
    }

    public TopicPartitionWriter getTopicPartitionWriter(TopicPartition tp) {
        return this.topicPartitionWriters.get(tp);
    }

    private Format<AzureStorageSinkConnectorConfig, String> createFormat()
        throws IllegalAccessException, InstantiationException, InvocationTargetException, NoSuchMethodException {
        return this.config.formatClass().getConstructor(AzureStorage.class).newInstance(this.storage);
    }

    private Partitioner<?> newPartitioner() throws IllegalAccessException, InstantiationException {
        Class<? extends Partitioner<?>> partitionerClass = this.config.partitionerClass();
        Partitioner<?> partitioner = (Partitioner<?>)partitionerClass.newInstance();
        Map<String, Object> plainValues = new HashMap<>(
            (Map<? extends String, ? extends Object>)this.config.plainValues()
        );
        Map<String, ?> originals = this.config.originals();

        for (Entry<String, ?> originalEntrySet : originals.entrySet()) {
            String originalKey = originalEntrySet.getKey();
            if (!plainValues.containsKey(originalKey)) {
                plainValues.put(originalKey, originals.get(originalKey));
            }
        }

        partitioner.configure(plainValues);
        return partitioner;
    }

    private TopicPartitionWriter newTopicPartitionWriter(TopicPartition tp) {
        return new TopicPartitionWriter(
            tp,
            this.writerProvider,
            this.partitioner,
            this.config,
            this.context,
            this.time,
            (AzureStorage<AzureStorageSinkConnectorConfig, ?>)this.storage
        );
    }

    private TopicPartitionWriter getTopicPartitionWriterOrThrow(TopicPartition tp) throws ConnectException {
        TopicPartitionWriter writer = this.topicPartitionWriters.get(tp);
        if (writer == null) {
            String errorMsg = String.format(
                "No writer found for topic partition %s. The record's topic-partition does not match any assigned "
                    + "partitions. Assigned partitions: %s",
                tp,
                this.topicPartitionWriters.keySet()
            );
            log.error(errorMsg);
            throw new ConnectException(errorMsg);
        } else {
            return writer;
        }
    }

    private boolean skipOnNullValue(SinkRecord record) {
        if (record.value() == null) {
            if (this.config.behaviorOnNullValue() == AzureStorageSinkConnectorConfig.BehaviorOnNullValues.IGNORE) {
                log.debug(
                    "Null valued record from topic '{}', partition {} and offset {} was skipped.",
                    new Object[]{record.topic(), record.kafkaPartition(), record.kafkaOffset()}
                );
                return true;
            } else {
                throw new ConnectException(
                    String.format(
                        "Null valued records are not writeable with current '%s' settings.", "behavior.on.null.values"
                    )
                );
            }
        } else {
            return false;
        }
    }
}
