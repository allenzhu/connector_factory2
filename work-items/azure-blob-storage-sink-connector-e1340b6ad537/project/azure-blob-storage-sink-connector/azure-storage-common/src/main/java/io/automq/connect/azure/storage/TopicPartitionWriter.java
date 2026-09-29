package io.automq.connect.azure.storage;

import com.microsoft.azure.storage.blob.StorageException;

import io.automq.common.utils.SystemTime;
import io.automq.common.utils.Time;
import io.automq.connect.azure.storage.errors.AzureFileExistsException;
import io.automq.connect.azure.storage.errors.AzureFileImmutableException;
import io.confluent.connect.storage.common.util.StringUtils;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.partitioner.DefaultPartitioner;
import io.confluent.connect.storage.partitioner.Partitioner;
import io.confluent.connect.storage.partitioner.TimeBasedPartitioner;
import io.confluent.connect.storage.partitioner.TimestampExtractor;
import io.confluent.connect.storage.schema.StorageSchemaCompatibility;
import io.confluent.connect.storage.util.DateTimeUtils;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.IllegalWorkerStateException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.errors.SchemaProjectorException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.stream.Collectors;

public class TopicPartitionWriter {
    private static final Logger log = LoggerFactory.getLogger(TopicPartitionWriter.class);
    private static final Time SYSTEM_TIME = new SystemTime();
    private static final String SCHEDULED_TIME_ROTATION = "Scheduled time rotation";
    private static final long DIAGNOSTIC_LOG_INTERVAL_MS = 300000L;
    private long lastDiagnosticLogTime = 0L;
    private final LinkedHashMap<String, String> commitFiles;
    private final Map<String, RecordWriter> writers;
    private final Map<String, Schema> currentSchemas;
    private final TopicPartition tp;
    private final Partitioner<?> partitioner;
    private final String partitionerClassName;
    private final boolean encodedPartitionSafeToLog;
    private final TimestampExtractor timestampExtractor;
    private final Queue<SinkRecord> buffer;
    private final SinkTaskContext context;
    private final int flushSize;
    private final int partitionerMaxOpenFiles;
    private final long rotateIntervalMs;
    private final long rotateScheduleIntervalMs;
    private final RecordWriterProvider<AzureStorageSinkConnectorConfig> writerProvider;
    private final Map<String, Long> startOffsets;
    private final Map<String, Long> recordCounts;
    private final StorageSchemaCompatibility compatibility;
    private final String extension;
    private final String zeroPadOffsetFormat;
    private final String dirDelim;
    private final String fileDelim;
    private final Time time;
    private final AzureStorageSinkConnectorConfig connectorConfig;
    private AzureStorage<AzureStorageSinkConnectorConfig, ?> storage;
    private String topicsDir;
    private State state;
    private int recordCount;
    private long nextScheduledRotation;
    private long currentOffset;
    private Long currentTimestamp;
    private String currentEncodedPartition;
    private Long baseRecordTimestamp;
    private Long offsetToCommit;
    private long timeoutMs;
    private long failureTime;
    private DateTimeZone timeZone;
    Map<Long, String> offsetToFilenameMap;

    public TopicPartitionWriter(
            TopicPartition tp,
            RecordWriterProvider<AzureStorageSinkConnectorConfig> writerProvider,
            Partitioner<?> partitioner,
            AzureStorageSinkConnectorConfig connectorConfig,
            SinkTaskContext context,
            AzureStorage<AzureStorageSinkConnectorConfig, ?> storage) {
        this(tp, writerProvider, partitioner, connectorConfig, context, SYSTEM_TIME, storage);
    }

    public TopicPartitionWriter(
            TopicPartition tp,
            RecordWriterProvider<AzureStorageSinkConnectorConfig> writerProvider,
            Partitioner<?> partitioner,
            AzureStorageSinkConnectorConfig connectorConfig,
            SinkTaskContext context,
            Time time,
            AzureStorage<AzureStorageSinkConnectorConfig, ?> storage) {
        this.connectorConfig = connectorConfig;
        this.storage = storage;
        this.time = time;
        this.tp = tp;
        this.context = context;
        this.writerProvider = writerProvider;
        this.partitioner = partitioner;
        this.partitionerClassName = partitioner.getClass().getSimpleName();
        this.encodedPartitionSafeToLog =
                partitioner instanceof TimeBasedPartitioner
                        || partitioner.getClass() == DefaultPartitioner.class;
        this.timestampExtractor =
                partitioner instanceof TimeBasedPartitioner
                        ? ((TimeBasedPartitioner) partitioner).getTimestampExtractor()
                        : null;
        this.flushSize = connectorConfig.flushSize();
        this.partitionerMaxOpenFiles = connectorConfig.partitionerMaxOpenFiles();
        this.topicsDir = connectorConfig.topicsDir();
        this.rotateIntervalMs = connectorConfig.rotateIntervalMs();
        this.rotateScheduleIntervalMs = connectorConfig.rotateScheduleIntervalMs();
        if (this.rotateScheduleIntervalMs > 0L) {
            this.timeZone = connectorConfig.partitionerTimeZone();
        }
        this.timeoutMs = connectorConfig.retryBackOff();
        this.compatibility = connectorConfig.schemaCompatibility();
        this.buffer = new LinkedList<SinkRecord>();
        this.commitFiles = new LinkedHashMap();
        this.offsetToFilenameMap = new HashMap<Long, String>();
        this.writers = new HashMap<String, RecordWriter>();
        this.currentSchemas = new HashMap<String, Schema>();
        this.startOffsets = new HashMap<String, Long>();
        this.recordCounts = new HashMap<String, Long>();
        this.state = State.WRITE_STARTED;
        this.failureTime = -1L;
        this.currentOffset = -1L;
        this.dirDelim = connectorConfig.directoryDelimiter();
        this.fileDelim = connectorConfig.fileDelimiter();
        this.extension = writerProvider.getExtension();
        this.zeroPadOffsetFormat = "%0" + connectorConfig.filenameOffsetZeroPadWidth() + "d";
        this.setNextScheduledRotation();
    }

    public void write() {
        long now = this.time.milliseconds();
        this.logDiagnosticInfoIfNeeded(now);
        if (this.failureTime > 0L && now - this.failureTime < this.timeoutMs) {
            return;
        }
        this.failureTime = -1L;
        this.resetExpiredScheduledRotationIfNoPendingRecords(now);
        while (!this.buffer.isEmpty()) {
            try {
                this.executeState(now);
            } catch (IllegalWorkerStateException | SchemaProjectorException e) {
                throw new ConnectException(e);
            }
        }
        this.commitOnTimeIfNoData(now);
    }

    private void resetExpiredScheduledRotationIfNoPendingRecords(long now) {
        if (this.recordCount == 0 && this.shouldApplyScheduledRotation(now)) {
            this.setNextScheduledRotation();
        }
    }

    private void extractAndSetTimestamp(SinkRecord record, long now) {
        if (this.timestampExtractor != null) {
            try {
                this.currentTimestamp =
                        this.timestampExtractor.extract((ConnectRecord<?>) record, now);
                if (this.baseRecordTimestamp == null) {
                    this.baseRecordTimestamp = this.currentTimestamp;
                }
            } catch (DataException e) {
                log.error(
                        "Failed to extract timestamp from record: topic={}, partition={},"
                                + " offset={}",
                        new Object[]{
                                record.topic(), record.kafkaPartition(), record.kafkaOffset(), e
                        });
                throw e;
            }
        }
    }

    private void executeState(long now) {
        switch (this.state) {
            case WRITE_STARTED:
            {
                this.pause();
                this.nextState();
            }
            case WRITE_PARTITION_PAUSED:
            {
                SinkRecord record = this.buffer.peek();
                this.extractAndSetTimestamp(record, now);
                Schema valueSchema = record.valueSchema();
                String encodedPartition = this.partitioner.encodePartition(record, now);
                Schema currentValueSchema = this.currentSchemas.get(encodedPartition);
                if (currentValueSchema == null) {
                    this.currentSchemas.put(encodedPartition, valueSchema);
                    currentValueSchema = valueSchema;
                }
                if (this.offsetToFilenameMap.size()
                        < this.connectorConfig.getInt("max.files.scan.limit")) {
                    this.offsetToFilenameMap.put(
                            record.kafkaOffset(), this.getCommitFilename(record));
                }
                if (!this.checkRotationOrAppend(
                        record, currentValueSchema, valueSchema, encodedPartition, now)) break;
            }
            case SHOULD_ROTATE:
            {
                this.commitFiles();
                this.nextState();
            }
            case FILE_COMMITTED:
            {
                this.setState(State.WRITE_PARTITION_PAUSED);
                break;
            }
            default:
            {
                log.error(
                        "{} is not a valid state to write record for topic partition {}.",
                        (Object) this.state,
                        (Object) this.tp);
            }
        }
    }

    private boolean checkRotationOrAppend(
            SinkRecord record,
            Schema currentValueSchema,
            Schema valueSchema,
            String encodedPartition,
            long now) {
        if (this.compatibility
                .shouldChangeSchema((ConnectRecord<?>) record, null, currentValueSchema)
                .isInCompatible()
                && this.recordCount > 0) {
            log.info(
                    "ROTATION TRIGGERED: Schema incompatibility detected for topic-partition {},"
                            + " encoded-partition: {}, current-encoded-partition: {}, incompatibility"
                            + " type: {}, record count: {}, current offset: {}",
                    this.tp,
                    this.partitionForLogging(encodedPartition),
                    this.partitionForLogging(this.currentEncodedPartition),
                    "schema_change",
                    this.recordCount,
                    this.currentOffset);
            this.currentSchemas.put(encodedPartition, valueSchema);
            this.nextState();
        } else if (this.rotateOnTime(encodedPartition, this.currentTimestamp, now)) {
            long timeDiff =
                    this.currentTimestamp != null && this.baseRecordTimestamp != null
                            ? this.currentTimestamp - this.baseRecordTimestamp
                            : 0L;
            String rotationReason =
                    this.determineTimeBasedRotationReason(
                            encodedPartition, this.currentTimestamp, now);
            log.info(
                    "ROTATION TRIGGERED: {} for topic-partition {}, encoded-partition: {},"
                            + " current-encoded-partition: {}, time elapsed: {}ms (limit: {}ms), record"
                            + " count: {}",
                    rotationReason,
                    this.tp,
                    this.partitionForLogging(encodedPartition),
                    this.partitionForLogging(this.currentEncodedPartition),
                    timeDiff,
                    SCHEDULED_TIME_ROTATION.equals(rotationReason)
                            ? this.rotateScheduleIntervalMs
                            : this.rotateIntervalMs,
                    this.recordCount);
            this.setNextScheduledRotation();
            this.nextState();
        } else if (this.rotateOnPartitionerMaxOpenFiles(encodedPartition)) {
            log.info(
                    "ROTATION TRIGGERED: Max open files limit reached for topic-partition {},"
                            + " encoded-partition: {}, current-encoded-partition: {}, open files: {}"
                            + " (limit: {})",
                    this.tp,
                    this.partitionForLogging(encodedPartition),
                    this.partitionForLogging(this.currentEncodedPartition),
                    this.commitFiles.size(),
                    this.partitionerMaxOpenFiles);
            this.nextState();
        } else {
            this.currentEncodedPartition = encodedPartition;
            SinkRecord projectedRecord =
                    this.compatibility.project(record, null, currentValueSchema);
            this.writeRecord(projectedRecord);
            this.buffer.poll();
            if (this.rotateOnSize()) {
                log.info(
                        "ROTATION TRIGGERED: Flush size limit reached for topic-partition {},"
                                + " encoded-partition: {}, current encoded-partition: {}, records"
                                + " processed: {} (limit: {})",
                        this.tp,
                        this.partitionForLogging(encodedPartition),
                        this.partitionForLogging(this.currentEncodedPartition),
                        this.recordCount,
                        this.flushSize);
                this.nextState();
            } else {
                return false;
            }
        }
        return true;
    }

    private void commitOnTimeIfNoData(long now) {
        if (this.buffer.isEmpty()) {
            if (this.recordCount > 0
                    && this.rotateOnTime(
                    this.currentEncodedPartition, this.currentTimestamp, now)) {
                String rotationReason =
                        this.determineTimeBasedRotationReason(
                                this.currentEncodedPartition, this.currentTimestamp, now);
                log.info(
                        "ROTATION TRIGGERED: {} for topic-partition {}, encoded-partition: {}, time"
                                + " interval: {}ms, flush size limit: {}",
                        rotationReason,
                        this.tp,
                        this.partitionForLogging(this.currentEncodedPartition),
                        SCHEDULED_TIME_ROTATION.equals(rotationReason)
                                ? this.rotateScheduleIntervalMs
                                : this.rotateIntervalMs,
                        this.flushSize);
                this.setNextScheduledRotation();
                this.commitFiles();
            }
            this.resume();
            this.setState(State.WRITE_STARTED);
        }
    }

    public void close() throws ConnectException {
        log.debug("Closing TopicPartitionWriter {}", (Object) this.tp);
        for (RecordWriter writer : this.writers.values()) {
            writer.close();
        }
        this.writers.clear();
        this.startOffsets.clear();
        this.recordCounts.clear();
    }

    public void buffer(SinkRecord sinkRecord) {
        this.buffer.add(sinkRecord);
    }

    public Long getOffsetToCommitAndReset() {
        Long latest = this.offsetToCommit;
        this.offsetToCommit = null;
        return latest;
    }

    public Long currentStartOffset() {
        return this.minStartOffset();
    }

    public long getCurrentOffset() {
        return this.currentOffset;
    }

    public void failureTime(long when) {
        this.failureTime = when;
    }

    private Long minStartOffset() {
        Optional<Long> minStartOffset =
                this.startOffsets.values().stream().min(Comparator.comparing(Long::valueOf));
        return minStartOffset.isPresent() ? minStartOffset.get() : null;
    }

    private String getDirectoryPrefix(String encodedPartition) {
        return this.partitioner.generatePartitionedPath(this.tp.topic(), encodedPartition);
    }

    private void nextState() {
        this.state = this.state.next();
    }

    private void setState(State state) {
        this.state = state;
    }

    private boolean shouldRotateFileOnPartitionChange(String encodedPartition) {
        boolean encodedPartitionChanged;
        boolean bl =
                encodedPartitionChanged = !encodedPartition.equals(this.currentEncodedPartition);
        if (this.connectorConfig.rotateFileOnPartitionChange()) {
            return encodedPartitionChanged;
        }
        return this.rotateIntervalMs > 0L && encodedPartitionChanged;
    }

    private boolean rotateOnTime(String encodedPartition, Long recordTimestamp, long now) {
        if (this.recordCount <= 0) {
            return false;
        }
        boolean doPeriodicRotation = false;
        boolean doRotateFileOnPartitionChange = false;
        if (this.timestampExtractor != null) {
            doPeriodicRotation =
                    this.rotateIntervalMs > 0L
                            && recordTimestamp - this.baseRecordTimestamp >= this.rotateIntervalMs;
            doRotateFileOnPartitionChange =
                    this.shouldRotateFileOnPartitionChange(encodedPartition);
        }
        boolean doScheduledRotation = this.shouldApplyScheduledRotation(now);
        boolean shouldRotate =
                doPeriodicRotation || doRotateFileOnPartitionChange || doScheduledRotation;
        log.trace(
                "rotateOnTime check: tp='{}', recordCount='{}', encodedPartition='{}',"
                        + " currentEncodedPartition='{}', rotateIntervalMs='{}',"
                        + " baseRecordTimestamp='{}', recordTimestamp='{}', now='{}',"
                        + " timestampExtractor={}, doRotateFileOnPartitionChange={},"
                        + " doPeriodicRotation={}, doScheduledRotation={}; shouldRotate: {}",
                this.tp,
                this.recordCount,
                encodedPartition,
                this.currentEncodedPartition,
                this.rotateIntervalMs,
                this.baseRecordTimestamp,
                recordTimestamp,
                now,
                this.timestampExtractor != null ? "present" : "null",
                doRotateFileOnPartitionChange,
                doPeriodicRotation,
                doScheduledRotation,
                shouldRotate);
        return shouldRotate;
    }

    private boolean shouldApplyScheduledRotation(long now) {
        boolean scheduledRotation =
                this.rotateScheduleIntervalMs > 0L && now >= this.nextScheduledRotation;
        log.trace(
                "Should apply scheduled rotation for topic-partition '{}':"
                        + " (rotateScheduleIntervalMs: '{}', nextScheduledRotation: '{}', now: '{}')?"
                        + " {}",
                this.tp,
                this.rotateScheduleIntervalMs,
                this.nextScheduledRotation,
                now,
                scheduledRotation);
        return scheduledRotation;
    }

    private void setNextScheduledRotation() {
        if (this.rotateScheduleIntervalMs > 0L) {
            long now = this.time.milliseconds();
            this.nextScheduledRotation =
                    DateTimeUtils.getNextTimeAdjustedByDay(
                            now, this.rotateScheduleIntervalMs, this.timeZone);
            if (log.isDebugEnabled()) {
                log.debug(
                        "Update scheduled rotation timer. Next rotation for {} will be at {}",
                        (Object) this.tp,
                        (Object)
                                new DateTime(this.nextScheduledRotation)
                                        .withZone(this.timeZone)
                                        .toString());
            }
        }
    }

    private boolean rotateOnPartitionerMaxOpenFiles(String encodedPartition) {
        if (this.partitionerMaxOpenFiles == -1) {
            return false;
        }
        boolean rotate =
                !this.commitFiles.containsKey(encodedPartition)
                        && this.commitFiles.size() == this.partitionerMaxOpenFiles;
        log.trace(
                "Should apply rotation on max open files for topic-partition '{}':"
                        + " (partitionerMaxOpenFiles: '{}', commitFiles.size(): '{}')? {}",
                this.tp,
                this.partitionerMaxOpenFiles,
                this.commitFiles.size(),
                rotate);
        return rotate;
    }

    private boolean rotateOnSize() {
        boolean messageSizeRotation = this.recordCount >= this.flushSize;
        log.trace(
                "Should apply size-based rotation (count {} >= flush size {})? {}",
                this.recordCount,
                this.flushSize,
                messageSizeRotation);
        return messageSizeRotation;
    }

    private void pause() {
        log.trace("Pausing writer for topic-partition '{}'", (Object) this.tp);
        this.context.pause(new TopicPartition[]{this.tp});
    }

    private void resume() {
        log.trace("Resuming writer for topic-partition '{}'", (Object) this.tp);
        this.context.resume(new TopicPartition[]{this.tp});
    }

    private RecordWriter getWriter(SinkRecord record, String encodedPartition)
            throws ConnectException, AzureFileExistsException {
        if (this.writers.containsKey(encodedPartition)) {
            return this.writers.get(encodedPartition);
        }
        String commitFilename = this.getCommitFilename(encodedPartition);
        RecordWriter writer =
                this.writerProvider.getRecordWriter(this.connectorConfig, commitFilename);
        this.writers.put(encodedPartition, writer);
        return writer;
    }

    private long findNextAvailableFile(String encodedPartition) {
        long startOffset = this.startOffsets.get(encodedPartition) + 1L;
        long targetEndOffset =
                startOffset + (long) this.connectorConfig.getInt("max.files.scan.limit").intValue();
        log.info(
                "Scanning for available files for topic-partition {} (encoded-partition: {})"
                        + " start_offset:{}",
                this.tp,
                this.partitionForLogging(encodedPartition),
                startOffset);
        do {
            try {
                if (!this.offsetToFilenameMap.containsKey(startOffset)) {
                    log.info("Start offset {} not present in offsets map. ", (Object) startOffset);
                    return startOffset;
                }
                if (!this.storage.exists(this.offsetToFilenameMap.get(startOffset))) {
                    log.info(
                            "File for topic-partition {} (encoded-partition: {}) start_offset {}"
                                    + " does not exist in Azure. Next target offset to reset to is {}",
                            this.tp,
                            this.partitionForLogging(encodedPartition),
                            startOffset,
                            startOffset);
                    return startOffset;
                }
            } catch (StorageException e) {
                if (e.statusCode() == 403) {
                    log.warn("Connector failed with 403 error. Incrementing offset by 1", e);
                    return startOffset;
                }
                throw e;
            }
        } while (++startOffset < targetEndOffset);
        log.info("Max scanning limit reached. Resetting offset to {}", (Object) targetEndOffset);
        return targetEndOffset;
    }

    private String getCommitFilename(String encodedPartition) {
        String commitFile;
        if (this.commitFiles.containsKey(encodedPartition)) {
            commitFile = this.commitFiles.get(encodedPartition);
        } else {
            long startOffset = this.startOffsets.get(encodedPartition);
            String prefix = this.getDirectoryPrefix(encodedPartition);
            commitFile = this.fileKeyToCommit(prefix, startOffset);
            this.commitFiles.put(encodedPartition, commitFile);
        }
        return commitFile;
    }

    String getCommitFilename(SinkRecord sinkRecord) {
        String prefix = this.getDirectoryPrefix(this.partitioner.encodePartition(sinkRecord));
        return this.fileKeyToCommit(prefix, sinkRecord.kafkaOffset());
    }

    private String fileKey(String topicsPrefix, String keyPrefix, String name) {
        String suffix = keyPrefix + this.dirDelim + name;
        return StringUtils.isNotBlank(topicsPrefix)
                ? topicsPrefix + this.dirDelim + suffix
                : suffix;
    }

    private String fileKeyToCommit(String dirPrefix, long startOffset) {
        String name =
                this.tp.topic()
                        + this.fileDelim
                        + this.tp.partition()
                        + this.fileDelim
                        + String.format(this.zeroPadOffsetFormat, startOffset)
                        + this.extension;
        return this.fileKey(this.topicsDir, dirPrefix, name);
    }

    private void writeRecord(SinkRecord record) {
        this.currentOffset = record.kafkaOffset();
        if (!this.startOffsets.containsKey(this.currentEncodedPartition)) {
            log.trace(
                    "Setting writer's start offset for '{}' to {}",
                    (Object) this.currentEncodedPartition,
                    (Object) this.currentOffset);
            this.startOffsets.put(this.currentEncodedPartition, this.currentOffset);
            this.recordCounts.put(this.currentEncodedPartition, 0L);
        }
        try {
            RecordWriter writer = this.getWriter(record, this.currentEncodedPartition);
            writer.write(record);
        } catch (AzureFileExistsException e) {
            long nextStartOffset = this.findNextAvailableFile(this.currentEncodedPartition);
            log.info(
                    "Next available offset for topic-partition {} (encoded-partition: {}) is {}",
                    this.tp,
                    this.partitionForLogging(this.currentEncodedPartition),
                    nextStartOffset);
            this.startOffsets.put(this.currentEncodedPartition, nextStartOffset);
            throw e;
        }
        ++this.recordCount;
        this.recordCounts.put(
                this.currentEncodedPartition,
                this.recordCounts.getOrDefault(this.currentEncodedPartition, 0L) + 1L);
    }

    private void commitFiles() {
        int filesToCommit = this.commitFiles.size();
        String rotationStats = this.formatRotationStatsForLogging();
        try {
            for (Map.Entry<String, String> entry : this.commitFiles.entrySet()) {
                String encodedPartition = entry.getKey();
                this.commitFile(encodedPartition);
                this.startOffsets.remove(encodedPartition);
                this.recordCounts.remove(encodedPartition);
            }
        } catch (AzureFileImmutableException e) {
            throw e;
        } catch (ConnectException e) {
            throw new RetriableException((Throwable) e);
        }
        this.offsetToCommit = this.currentOffset + 1L;
        this.commitFiles.clear();
        this.currentSchemas.clear();
        this.offsetToFilenameMap.clear();
        this.recordCount = 0;
        this.baseRecordTimestamp = null;
        log.info(
                "FILES COMMITTED: Topic-partition {}, files: {}, target commit offset: {}, records"
                        + " per file: {}",
                this.tp,
                filesToCommit,
                this.offsetToCommit,
                rotationStats);
    }

    private void commitFile(String encodedPartition) {
        if (!this.startOffsets.containsKey(encodedPartition)) {
            log.warn(
                    "Tried to commit file with missing starting offset for topic-partition {}"
                            + " (encoded-partition: {}). Ignoring.",
                    (Object) this.tp,
                    (Object) this.partitionForLogging(encodedPartition));
            return;
        }
        if (this.writers.containsKey(encodedPartition)) {
            RecordWriter writer = this.writers.get(encodedPartition);
            try {
                writer.commit();
            } catch (AzureFileExistsException e) {
                long nextStartOffset = this.findNextAvailableFile(encodedPartition);
                log.info(
                        "Next available offset for topic-partition {} (encoded-partition: {}) is"
                                + " {}",
                        this.tp,
                        this.partitionForLogging(encodedPartition),
                        nextStartOffset);
                this.startOffsets.put(encodedPartition, nextStartOffset);
                throw e;
            }
            this.writers.remove(encodedPartition);
        }
    }

    private void logDiagnosticInfoIfNeeded(long now) {
        if (now - this.lastDiagnosticLogTime >= 300000L) {
            log.info(
                    "DIAGNOSTIC: Connector has {} total buffered records for {} (flush size limit:"
                            + " {}, partitioner max open files limit: {}), time-based rotation: {},"
                            + " scheduled rotation: {}, active partitions: {}",
                    this.recordCount,
                    this.tp,
                    this.flushSize,
                    this.partitionerMaxOpenFiles,
                    this.rotateIntervalMs > 0L ? "ENABLED" : "DISABLED",
                    this.rotateScheduleIntervalMs > 0L ? "ENABLED" : "DISABLED",
                    this.recordCounts.size());
            this.lastDiagnosticLogTime = now;
        }
    }

    private String determineTimeBasedRotationReason(
            String encodedPartition, Long recordTimestamp, long now) {
        boolean hasValidTimestamps;
        if (this.timestampExtractor != null
                && this.shouldRotateFileOnPartitionChange(encodedPartition)) {
            return "Partition change rotation";
        }
        boolean bl =
                hasValidTimestamps = this.baseRecordTimestamp != null && recordTimestamp != null;
        if (this.rotateIntervalMs > 0L
                && this.timestampExtractor != null
                && hasValidTimestamps
                && recordTimestamp - this.baseRecordTimestamp >= this.rotateIntervalMs) {
            return "Periodic time interval rotation";
        }
        if (this.shouldApplyScheduledRotation(now)) {
            return SCHEDULED_TIME_ROTATION;
        }
        return "Time-based rotation";
    }

    private String formatRotationStatsForLogging() {
        if (this.recordCounts == null || this.recordCounts.isEmpty()) {
            return "no active partitions";
        }
        return this.recordCounts.entrySet().stream()
                .map(
                        e ->
                                this.partitionForLogging((String) e.getKey())
                                        + ":"
                                        + e.getValue()
                                        + " records")
                .collect(Collectors.joining(", "));
    }

    private String partitionForLogging(String encodedPartition) {
        return this.encodedPartitionSafeToLog
                ? encodedPartition
                : "<redacted:" + this.partitionerClassName + ">";
    }

    public String toString() {
        return "TopicPartitionWriter{tp="
                + this.tp
                + ", extension='"
                + this.extension
                + '\''
                + ", time="
                + this.time
                + ", topicsDir='"
                + this.topicsDir
                + '\''
                + ", currentOffset="
                + this.currentOffset
                + ", currentTimestamp="
                + this.currentTimestamp
                + ", currentEncodedPartition='"
                + this.currentEncodedPartition
                + '\''
                + '}';
    }

    private static enum State {
        WRITE_STARTED,
        WRITE_PARTITION_PAUSED,
        SHOULD_ROTATE,
        FILE_COMMITTED;

        private static final State[] VALS;

        public State next() {
            return VALS[(this.ordinal() + 1) % VALS.length];
        }

        static {
            VALS = State.values();
        }
    }
}
