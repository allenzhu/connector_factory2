package io.automq.connect.gcs;

import com.google.cloud.storage.StorageException;
import io.automq.common.utils.SystemTime;
import io.automq.common.utils.Time;
import io.automq.connect.gcs.errors.FileExistsException;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.common.util.StringUtils;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.partitioner.DefaultPartitioner;
import io.confluent.connect.storage.partitioner.Partitioner;
import io.confluent.connect.storage.partitioner.TimeBasedPartitioner;
import io.confluent.connect.storage.partitioner.TimestampExtractor;
import io.confluent.connect.storage.schema.StorageSchemaCompatibility;
import io.confluent.connect.storage.util.DateTimeUtils;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.stream.Collectors;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.IllegalWorkerStateException;
import org.apache.kafka.connect.errors.SchemaProjectorException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TopicPartitionWriter {
    private static final Logger log = LoggerFactory.getLogger(TopicPartitionWriter.class);
    private static final String SCHEDULED_TIME_ROTATION = "Scheduled time rotation";
    private static final long DIAGNOSTIC_LOG_INTERVAL_MS = 300000L;
    private long lastDiagnosticLogTime = 0L;
    private final Map<String, String> commitFiles;
    private final Map<String, RecordWriter> writers;
    private final Map<String, Schema> currentSchemas;
    private final TopicPartition tp;
    private final Partitioner<?> partitioner;
    private final String partitionerClassName;
    private final boolean encodedPartitionSafeToLog;
    private final TimestampExtractor timestampExtractor;
    private final GcsStorage storage;
    private String topicsDir;
    private State state;
    private final Queue<SinkRecord> buffer;
    private final SinkTaskContext context;
    private int recordCount;
    private final int flushSize;
    private final int partitionerMaxOpenFiles;
    private final long rotateIntervalMs;
    private final long rotateScheduleIntervalMs;
    private long nextScheduledRotation;
    private long currentOffset;
    private Long currentTimestamp;
    private String currentEncodedPartition;
    private Long baseRecordTimestamp;
    private Long offsetToCommit;
    private final RecordWriterProvider<GcsSinkConnectorConfig> writerProvider;
    private final Map<String, Long> startOffsets;
    private final Map<String, Long> recordCounts;
    private long timeoutMs;
    private long failureTime;
    private final StorageSchemaCompatibility compatibility;
    private final String extension;
    private final String zeroPadOffsetFormat;
    private final String dirDelim;
    private final String fileDelim;
    private final Time time;
    private DateTimeZone timeZone;
    private final GcsSinkConnectorConfig connectorConfig;
    private final ErrantRecordReporter reporter;
    private final long maxWriteDurationMs;
    private long writeDeadline;
    private static final Time SYSTEM_TIME = new SystemTime();
    boolean isPaused = false;
    protected final Map<Long, String> offsetToFilenameMap;

    TopicPartitionWriter(TopicPartition tp, GcsStorage storage,
        RecordWriterProvider<GcsSinkConnectorConfig> writerProvider, Partitioner<?> partitioner,
        GcsSinkConnectorConfig connectorConfig, SinkTaskContext context, Time time) {
        this.connectorConfig = connectorConfig;
        this.time = time;
        this.tp = tp;
        this.storage = storage;
        this.context = context;
        this.writerProvider = writerProvider;
        this.partitioner = partitioner;
        this.partitionerClassName = partitioner.getClass().getSimpleName();
        this.encodedPartitionSafeToLog =
            partitioner instanceof TimeBasedPartitioner || partitioner.getClass() == DefaultPartitioner.class;
        this.timestampExtractor = partitioner instanceof TimeBasedPartitioner
            ? ((TimeBasedPartitioner)partitioner).getTimestampExtractor()
            : null;
        this.flushSize = connectorConfig.getInt("flush.size");
        this.partitionerMaxOpenFiles = connectorConfig.getInt("partitioner.max.open.files");
        this.topicsDir = connectorConfig.getString("topics.dir");
        this.rotateIntervalMs = connectorConfig.getLong("rotate.interval.ms");
        if (this.rotateIntervalMs > 0L && this.timestampExtractor == null) {
            log.warn("Property '{}' is set to '{}ms' but partitioner is not an instance of '{}'. This property"
                + " is ignored.",
                new Object[]{"rotate.interval.ms", this.rotateIntervalMs, TimeBasedPartitioner.class.getName()});
        }
        this.rotateScheduleIntervalMs = connectorConfig.getLong("rotate.schedule.interval.ms");
        if (this.rotateScheduleIntervalMs > 0L) {
            this.timeZone = DateTimeZone.forID((String)connectorConfig.getString("timezone"));
        }
        this.timeoutMs = connectorConfig.getLong("retry.backoff.ms");
        this.compatibility =
            StorageSchemaCompatibility.getCompatibility((String)connectorConfig.getString("schema.compatibility"));
        ErrantRecordReporter returnedReporter = null;
        try {
            returnedReporter = context.errantRecordReporter();
        } catch (NoClassDefFoundError | NoSuchMethodError | UnsupportedOperationException throwable) {
            // empty catch block
        }
        this.reporter = returnedReporter;
        this.buffer = new LinkedList<SinkRecord>();
        this.commitFiles = new LinkedHashMap<String, String>();
        this.writers = new HashMap<String, RecordWriter>();
        this.currentSchemas = new HashMap<String, Schema>();
        this.startOffsets = new HashMap<String, Long>();
        this.recordCounts = new HashMap<String, Long>();
        this.state = State.WRITE_STARTED;
        this.failureTime = -1L;
        this.currentOffset = -1L;
        this.dirDelim = connectorConfig.getString("directory.delim");
        this.fileDelim = connectorConfig.getString("file.delim");
        this.extension = writerProvider.getExtension();
        this.zeroPadOffsetFormat = "%0" + connectorConfig.getInt("filename.offset.zero.pad.width") + "d";
        this.maxWriteDurationMs = connectorConfig.getLong("max.write.duration.ms");
        this.writeDeadline = Long.MAX_VALUE;
        this.offsetToFilenameMap = new HashMap<Long, String>();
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
        while (!this.buffer.isEmpty() && !this.isWriteDeadlineExceeded()) {
            try {
                this.executeState(now);
            } catch (IllegalWorkerStateException e) {
                throw new ConnectException((Throwable)e);
            } catch (SchemaProjectorException e) {
                if (this.reporter != null) {
                    this.reporter.report(this.buffer.poll(), (Throwable)e);
                    log.warn("Writing errant record to DLQ", (Throwable)e);
                    continue;
                }
                throw e;
            }
        }
        if (!this.isWriteDeadlineExceeded()) {
            this.commitOnTimeIfNoData(now);
        }
        this.pauseOrResumeOnBuffer();
    }

    private void pauseOrResumeOnBuffer() {
        if (this.buffer.size() >= Math.max(this.flushSize, 1)) {
            this.pause();
        } else if (this.isPaused) {
            this.resume();
        }
    }

    private void resetExpiredScheduledRotationIfNoPendingRecords(long now) {
        if (this.recordCount == 0 && this.shouldApplyScheduledRotation(now)) {
            this.setNextScheduledRotation();
        }
    }

    public void setWriteDeadline(long currentTimeMs) {
        this.writeDeadline = currentTimeMs + this.maxWriteDurationMs;
        if (this.writeDeadline < 0L) {
            this.writeDeadline = Long.MAX_VALUE;
        }
    }

    protected boolean isWriteDeadlineExceeded() {
        boolean isExceeded = this.time.milliseconds() > this.writeDeadline;
        boolean bl = isExceeded;
        if (isExceeded) {
            log.info("Deadline exceeded for {}", (Object)this.tp);
        }
        return isExceeded;
    }

    private void executeState(long now) {
        switch (this.state) {
            case WRITE_STARTED: {
                this.pause();
                this.nextState();
            }
            case WRITE_PARTITION_PAUSED: {
                Schema currentValueSchema;
                String encodedPartition;
                SinkRecord record = this.buffer.peek();
                if (this.timestampExtractor != null) {
                    this.currentTimestamp = this.timestampExtractor.extract((ConnectRecord)record);
                    if (this.baseRecordTimestamp == null) {
                        this.baseRecordTimestamp = this.currentTimestamp;
                    }
                }
                Schema valueSchema = record.valueSchema();
                try {
                    encodedPartition = this.partitioner.encodePartition(record);
                } catch (ConnectException e) {
                    if (this.reporter != null) {
                        this.reporter.report(record, (Throwable)e);
                        this.buffer.poll();
                        break;
                    }
                    throw e;
                }
                if (this.offsetToFilenameMap.size() < this.connectorConfig.getInt("max.files.scan.limit")) {
                    this.offsetToFilenameMap.put(record.kafkaOffset(), this.getCommitFilename(record));
                }
                if ((currentValueSchema = this.currentSchemas.get(encodedPartition)) == null) {
                    this.currentSchemas.put(encodedPartition, valueSchema);
                    currentValueSchema = valueSchema;
                }
                if (!this.checkRotationOrAppend(record, currentValueSchema, valueSchema, encodedPartition, now))
                    break;
            }
            case SHOULD_ROTATE: {
                if (this.isWriteDeadlineExceeded())
                    break;
                this.commitFiles();
                this.nextState();
            }
            case FILE_COMMITTED: {
                this.setState(State.WRITE_PARTITION_PAUSED);
                break;
            }
            default: {
                log.error("{} is not a valid state to write record for topic partition {}.", (Object)this.state,
                    (Object)this.tp);
            }
        }
    }

    private boolean checkRotationOrAppend(
        SinkRecord record, Schema currentValueSchema, Schema valueSchema, String encodedPartition, long now) {
        if (this.rotateOnTime(encodedPartition, this.currentTimestamp, now)) {
            long timeDiff = this.currentTimestamp != null && this.baseRecordTimestamp != null
                ? this.currentTimestamp - this.baseRecordTimestamp
                : 0L;
            String rotationReason = this.determineTimeBasedRotationReason(encodedPartition, this.currentTimestamp, now);
            log.info("ROTATION TRIGGERED: {} for topic-partition {}, encoded-partition: {}, time elapsed: {}ms"
                + " (limit: {}ms), record count: {}",
                new Object[]{rotationReason, this.tp, this.partitionForLogging(encodedPartition), timeDiff,
                    SCHEDULED_TIME_ROTATION.equals(rotationReason)
                        ? this.rotateScheduleIntervalMs
                        : this.rotateIntervalMs,
                    this.recordCount});
            this.setNextScheduledRotation();
            this.nextState();
            return true;
        }
        if (this.compatibility.shouldChangeSchema((ConnectRecord)record, null, currentValueSchema).isInCompatible()
            && this.recordCount > 0) {
            log.info("ROTATION TRIGGERED: Schema incompatibility detected for topic-partition {},"
                + " encoded-partition: {}, incompatibility type: {}, record count: {}, current"
                + " offset: {}",
                new Object[]{this.tp,
                    this.partitionForLogging(encodedPartition),
                    "schema_change",
                    this.recordCount,
                    this.currentOffset});
            this.currentSchemas.put(encodedPartition, valueSchema);
            this.nextState();
            return true;
        }
        if (this.rotateOnPartitionerMaxOpenFiles(encodedPartition)) {
            log.info("ROTATION TRIGGERED: Max open files limit reached for topic-partition {},"
                + " encoded-partition: {}, open files: {} (limit: {}), records per file: {}",
                new Object[]{this.tp, this.partitionForLogging(encodedPartition), this.commitFiles.size(),
                    this.partitionerMaxOpenFiles, this.formatRotationStatsForLogging()});
            this.nextState();
            return true;
        }
        SinkRecord projectedRecord = this.compatibility.project(record, null, currentValueSchema);
        boolean validRecord = this.writeRecord(projectedRecord, record, encodedPartition);
        this.buffer.poll();
        if (!validRecord) {
            return false;
        }
        if (this.rotateOnSize()) {
            log.info("ROTATION TRIGGERED: Flush size limit reached, total records across all partitions: {}"
                + " (limit: {}), records per file: {}",
                new Object[]{this.recordCount, this.flushSize, this.formatRotationStatsForLogging()});
            this.nextState();
            return true;
        }
        return false;
    }

    private boolean rotateOnPartitionerMaxOpenFiles(String encodedPartition) {
        if (this.partitionerMaxOpenFiles == -1) {
            return false;
        }
        int openFileCount = this.commitFiles.size();
        boolean rotate = !this.commitFiles.containsKey(encodedPartition)
            && openFileCount == this.partitionerMaxOpenFiles;
        log.trace("Should apply rotation on max open files for topic-partition '{}':"
            + " (partitionerMaxOpenFiles: '{}', commitFiles.size(): '{}')? {}",
            new Object[]{this.tp, this.partitionerMaxOpenFiles, this.commitFiles.size(), rotate});
        return rotate;
    }

    private void commitOnTimeIfNoData(long now) {
        if (this.buffer.isEmpty()) {
            if (this.recordCount > 0 && this.rotateOnTime(this.currentEncodedPartition, this.currentTimestamp, now)) {
                String rotationReason =
                    this.determineTimeBasedRotationReason(this.currentEncodedPartition, this.currentTimestamp, now);
                log.info("ROTATION TRIGGERED: {} for topic-partition {}, encoded-partition: {}, time interval:"
                    + " {}ms, flush size limit: {}, records per file: {}",
                    new Object[]{rotationReason, this.tp, this.partitionForLogging(this.currentEncodedPartition),
                        SCHEDULED_TIME_ROTATION.equals(rotationReason)
                            ? this.rotateScheduleIntervalMs
                            : this.rotateIntervalMs,
                        this.flushSize, this.formatRotationStatsForLogging()});
                this.setNextScheduledRotation();
                this.commitFiles();
            }
            this.resume();
            this.setState(State.WRITE_STARTED);
        }
    }

    public void close() throws ConnectException {
        log.debug("Closing TopicPartitionWriter {}", (Object)this.tp);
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

    public void failureTime(long when) {
        this.failureTime = when;
    }

    private Long minStartOffset() {
        Optional<Long> minStartOffset = this.startOffsets.values().stream().min(Comparator.comparing(Long::valueOf));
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

    private boolean rotateOnTime(String encodedPartition, Long recordTimestamp, long now) {
        if (this.recordCount <= 0) {
            return false;
        }
        boolean hasValidTimestamps = this.baseRecordTimestamp != null && recordTimestamp != null;
        boolean hasTimeBasedRotation =
            hasValidTimestamps && recordTimestamp - this.baseRecordTimestamp >= this.rotateIntervalMs;
        boolean periodicRotation = this.rotateIntervalMs > 0L && this.timestampExtractor != null
            && (hasTimeBasedRotation || !encodedPartition.equals(this.currentEncodedPartition));
        log.trace("Checking rotation on time with recordCount '{}' and encodedPartition '{}'",
            (Object)this.recordCount, (Object)encodedPartition);
        log.trace("Should apply periodic time-based rotation (rotateIntervalMs: '{}', baseRecordTimestamp:"
            + " '{}', timestamp: '{}')? {}",
            new Object[]{this.rotateIntervalMs, this.baseRecordTimestamp, recordTimestamp, periodicRotation});
        return periodicRotation || this.shouldApplyScheduledRotation(now);
    }

    private boolean shouldApplyScheduledRotation(long now) {
        boolean scheduledRotation = this.rotateScheduleIntervalMs > 0L && now >= this.nextScheduledRotation;
        log.trace("Should apply scheduled rotation: (rotateScheduleIntervalMs: '{}', nextScheduledRotation:"
            + " '{}', now: '{}')? {}",
            new Object[]{this.rotateScheduleIntervalMs, this.nextScheduledRotation, now, scheduledRotation});
        return scheduledRotation;
    }

    private void setNextScheduledRotation() {
        if (this.rotateScheduleIntervalMs > 0L) {
            long now = this.time.milliseconds();
            this.nextScheduledRotation = DateTimeUtils.getNextTimeAdjustedByDay(
                (long)now, (long)this.rotateScheduleIntervalMs, (DateTimeZone)this.timeZone);
            if (log.isDebugEnabled()) {
                log.debug("Update scheduled rotation timer. Next rotation for {} will be at {}", (Object)this.tp,
                    (Object)new DateTime(this.nextScheduledRotation).withZone(this.timeZone).toString());
            }
        }
    }

    private boolean rotateOnSize() {
        boolean messageSizeRotation = this.recordCount >= this.flushSize;
        log.trace("Should apply size-based rotation (count {} >= flush size {})? {}",
            new Object[]{this.recordCount, this.flushSize, messageSizeRotation});
        return messageSizeRotation;
    }

    private void pause() {
        log.trace("Pausing writer for topic-partition '{}'", (Object)this.tp);
        this.context.pause(new TopicPartition[]{this.tp});
        this.isPaused = true;
    }

    private void resume() {
        log.trace("Resuming writer for topic-partition '{}'", (Object)this.tp);
        this.context.resume(new TopicPartition[]{this.tp});
        this.isPaused = false;
    }

    private RecordWriter newWriter(String encodedPartition) throws ConnectException {
        String commitFilename = this.getCommitFilename(encodedPartition);
        log.debug(
            "Creating new writer for encoded-partition='{}'", (Object)this.partitionForLogging(encodedPartition));
        RecordWriter writer = this.writerProvider.getRecordWriter(this.connectorConfig, commitFilename);
        this.writers.put(encodedPartition, writer);
        return writer;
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

    protected String getCommitFilename(SinkRecord sinkRecord) {
        String prefix = this.getDirectoryPrefix(this.partitioner.encodePartition(sinkRecord));
        return this.fileKeyToCommit(prefix, sinkRecord.kafkaOffset());
    }

    private String fileKey(String topicsPrefix, String keyPrefix, String name) {
        String suffix = keyPrefix + this.dirDelim + name;
        return StringUtils.isNotBlank((String)topicsPrefix) ? topicsPrefix + this.dirDelim + suffix : suffix;
    }

    private String fileKeyToCommit(String dirPrefix, long startOffset) {
        String name = this.tp.topic() + this.fileDelim + this.tp.partition() + this.fileDelim
            + String.format(this.zeroPadOffsetFormat, startOffset) + this.extension;
        return this.fileKey(this.topicsDir, dirPrefix, name);
    }

    private boolean writeRecord(SinkRecord record, SinkRecord originalRecord, String encodedPartition) {
        RecordWriter writer = this.writers.get(encodedPartition);
        long currentOffsetIfSuccessful = record.kafkaOffset();
        boolean shouldRemoveWriter = false;
        boolean shouldRemoveStartOffset = false;
        boolean shouldRemoveCommitFilename = false;
        try {
            if (!this.startOffsets.containsKey(encodedPartition)) {
                log.trace("Setting writer's start offset for '{}' to {}", (Object)encodedPartition,
                    (Object)currentOffsetIfSuccessful);
                this.startOffsets.put(encodedPartition, currentOffsetIfSuccessful);
                shouldRemoveStartOffset = true;
            }
            if (writer == null) {
                if (!this.commitFiles.containsKey(encodedPartition)) {
                    shouldRemoveCommitFilename = true;
                }
                writer = this.newWriter(encodedPartition);
                shouldRemoveWriter = true;
            }
            this.tryWritingRecord(writer, record, encodedPartition);
        } catch (DataException e) {
            if (this.reporter != null) {
                if (shouldRemoveStartOffset) {
                    this.startOffsets.remove(encodedPartition);
                }
                if (shouldRemoveWriter) {
                    this.writers.remove(encodedPartition);
                }
                if (shouldRemoveCommitFilename) {
                    this.commitFiles.remove(encodedPartition);
                }
                this.reporter.report(originalRecord, (Throwable)e);
                log.warn("Errant record written to DLQ", (Throwable)e);
                return false;
            }
            throw new ConnectException((Throwable)e);
        }
        this.currentEncodedPartition = encodedPartition;
        this.currentOffset = record.kafkaOffset();
        if (shouldRemoveStartOffset) {
            log.trace("Setting writer's start offset for '{}' to {}", (Object)this.currentEncodedPartition,
                (Object)this.currentOffset);
            this.recordCounts.put(this.currentEncodedPartition, 0L);
        }
        ++this.recordCount;
        this.recordCounts.put(
            this.currentEncodedPartition, this.recordCounts.getOrDefault(this.currentEncodedPartition, 0L) + 1L);
        return true;
    }

    private void commitFiles() {
        int filesToCommit = this.commitFiles.size();
        String rotationStats = this.formatRotationStatsForLogging();
        for (Map.Entry<String, String> entry : this.commitFiles.entrySet()) {
            String encodedPartition = entry.getKey();
            this.commitFile(encodedPartition);
            log.debug("Committed encoded-partition {} for {}", (Object)this.partitionForLogging(encodedPartition),
                (Object)this.tp);
            this.startOffsets.remove(encodedPartition);
            this.recordCounts.remove(encodedPartition);
        }
        this.offsetToCommit = this.currentOffset + 1L;
        this.commitFiles.clear();
        this.currentSchemas.clear();
        this.offsetToFilenameMap.clear();
        this.recordCount = 0;
        this.baseRecordTimestamp = null;
        log.info("FILES COMMITTED: Topic-partition {}, files: {}, target commit offset: {}, records per"
            + " file: {}",
            new Object[]{this.tp, filesToCommit, this.offsetToCommit, rotationStats});
    }

    private void commitFile(String encodedPartition) {
        if (!this.startOffsets.containsKey(encodedPartition)) {
            log.warn("Tried to commit file with missing starting offset for topic-partition {}"
                + " (encoded-partition: {}). Ignoring.",
                (Object)this.tp, (Object)this.partitionForLogging(encodedPartition));
            return;
        }
        if (this.writers.containsKey(encodedPartition)) {
            RecordWriter writer = this.writers.get(encodedPartition);
            this.tryCommitFile(writer, encodedPartition);
            this.writers.remove(encodedPartition);
            log.debug("Removed writer for '{}'", (Object)this.partitionForLogging(encodedPartition));
        }
    }

    private void tryWritingRecord(RecordWriter writer, SinkRecord record, String encodedPartition) {
        try {
            writer.write(record);
        } catch (FileExistsException e) {
            long nextStartOffset = this.findNextAvailableFile(encodedPartition);
            log.info("Next available offset for topic-partition {} (encoded-partition: {}) is {}",
                new Object[]{this.tp, this.partitionForLogging(encodedPartition), nextStartOffset});
            this.startOffsets.put(encodedPartition, nextStartOffset);
            throw e;
        }
    }

    private void tryCommitFile(RecordWriter writer, String encodedPartition) {
        try {
            writer.commit();
        } catch (FileExistsException e) {
            long nextStartOffset = this.findNextAvailableFile(encodedPartition);
            log.info("Next available offset for topic-partition {} (encoded-partition: {}) is {}",
                new Object[]{this.tp, this.partitionForLogging(encodedPartition), nextStartOffset});
            this.startOffsets.put(encodedPartition, nextStartOffset);
            throw e;
        }
    }

    public long findNextAvailableFile(String encodedPartition) {
        long startOffset = this.startOffsets.get(encodedPartition) + 1L;
        long targetEndOffset = startOffset + (long)this.connectorConfig.getInt("max.files.scan.limit").intValue();
        log.info("Scanning for available files for topic-partition {} (encoded-partition: {})"
            + " start_offset:{}",
            new Object[]{this.tp, this.partitionForLogging(encodedPartition), startOffset});
        do {
            try {
                if (!this.offsetToFilenameMap.containsKey(startOffset)) {
                    log.info("Start offset {} not present in offsets map. Considering {} as next offset to process"
                        + " from",
                        (Object)startOffset, (Object)startOffset);
                    return startOffset;
                }
                if (!this.storage.exists(this.offsetToFilenameMap.get(startOffset))) {
                    log.info("File for topic-partition {} (encoded-partition: {}) start_offset {} does not exist"
                        + " in GCS. Next target offset to reset to is {}",
                        new Object[]{this.tp, partitionForLogging(encodedPartition), startOffset, startOffset});
                    return startOffset;
                }
                log.debug(
                    "File already exists for start_offset {}, checking for next available file", startOffset);
            } catch (StorageException e) {
                if (e.getCode() == 403) {
                    if (this.encodedPartitionSafeToLog) {
                        log.warn("Connector failed with 403 error. Incrementing offset by 1", (Throwable)e);
                    } else {
                        log.warn("Connector failed with 403 error for topic-partition {}. Incrementing offset by 1",
                            this.tp, e);
                    }
                    return startOffset;
                }
                throw e;
            }
        } while (++startOffset < targetEndOffset);
        log.info("Max scanning limit reached. Resetting offset to {}", (Object)targetEndOffset);
        return targetEndOffset;
    }

    public long getBufferMemoryBytes() {
        int partSize = this.connectorConfig.getPartSize();
        return (long)this.writers.size() * (long)partSize;
    }

    private void logDiagnosticInfoIfNeeded(long now) {
        if (now - this.lastDiagnosticLogTime >= 300000L) {
            long bufferMemoryBytes = this.getBufferMemoryBytes();
            long bufferMemoryMB = bufferMemoryBytes / 0x100000L;
            log.info("DIAGNOSTIC: Partition {} is using {} MB buffer memory with {} open writers and {}"
                + " buffered records (flush size : {}, max open files: {}, time-based rotation: {},"
                + " scheduled rotation: {}, active partitions: {})",
                new Object[]{this.tp, bufferMemoryMB, this.writers.size(), this.recordCount, this.flushSize,
                    this.partitionerMaxOpenFiles, this.rotateIntervalMs > 0L ? "ENABLED" : "DISABLED",
                    this.rotateScheduleIntervalMs > 0L ? "ENABLED" : "DISABLED", this.recordCounts.size()});
            this.lastDiagnosticLogTime = now;
        }
    }

    private String determineTimeBasedRotationReason(String encodedPartition, Long recordTimestamp, long now) {
        if (!encodedPartition.equals(this.currentEncodedPartition)) {
            return "Partition change rotation";
        }
        boolean hasValidTimestamps = this.baseRecordTimestamp != null && recordTimestamp != null;
        boolean bl = hasValidTimestamps;
        if (this.rotateIntervalMs > 0L && this.timestampExtractor != null && hasValidTimestamps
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
        return this.recordCounts.entrySet()
                                .stream()
                                .map(e -> this.partitionForLogging((String)e.getKey()) + ":" + e.getValue() + " records")
                                .collect(Collectors.joining(", "));
    }

    private String partitionForLogging(String encodedPartition) {
        return this.encodedPartitionSafeToLog ? encodedPartition : "<redacted:" + this.partitionerClassName + ">";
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
