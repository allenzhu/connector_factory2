package io.automq.connect.cloud.storage.source;

import io.automq.connect.cloud.storage.source.util.FileListConverter;
import io.automq.connect.cloud.storage.source.util.FileOffset;
import io.automq.connect.cloud.storage.source.util.RegexListTopicMapper;
import io.automq.connect.cloud.storage.source.util.SourceRecordOffset;
import io.automq.connect.cloud.storage.source.util.StorageObjectSourceReader;
import io.automq.connect.storage.partitioner.Partitioner;

import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

public abstract class GenericStorageSourceTask<C extends StorageSourceConnectorConfig> extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(GenericStorageSourceTask.class);
    public static final String SOURCE_PARTITION_KEY = "taskId";
    private static final int SLEEP_IF_NO_FILES_DURATION_MS = 1000;
    protected C config;
    private GenericStorageSourceTaskConfig taskConfig;
    private Map<String, FileOffset> fileOffset = new HashMap<String, FileOffset>();
    protected Partitioner partitioner;
    protected SourceStorage storage;
    private StorageObject currentObject;
    private StorageObjectSourceReader sourceReader;
    private OffsetStorageReader offsetStorageReader;
    private Instant currentTimestamp = Instant.MIN;
    private Instant earliestTimestamp;
    private TreeMap<Instant, List<StorageObjectMetadata>> files;
    private List<StorageObjectMetadata> currentBatch;
    private ListIterator<StorageObjectMetadata> currentIndex;
    private StorageObjectMetadata currentObjectMetadata;
    private List<StorageObjectMetadata> completedObjects;
    private RegexListTopicMapper topicMapper;
    private String taskId;
    private String devNullTopic;
    private final FileListConverter fileListConverter = new FileListConverter();

    public GenericStorageSourceTask() {
    }

    protected GenericStorageSourceTask(Map<String, String> props, SourceStorage sourceStorage) {
        this();
        this.taskConfig = new GenericStorageSourceTaskConfig(props);
        this.config = this.createConfig(props);
        this.fileOffset = new HashMap<String, FileOffset>();
        this.storage = sourceStorage;
        this.devNullTopic =
                ((StorageSourceConnectorConfig) ((Object) this.config)).getParseErrorTopicPrefix()
                        + "-"
                        + this.connectorName();
        this.sourceReader =
                new StorageObjectSourceReader(
                        (StorageSourceConnectorConfig) ((Object) this.config),
                        this.fileListConverter);
    }

    protected abstract C createConfig(Map<String, String> var1);

    protected abstract SourceStorage createStorage();

    public void start(Map<String, String> props) {
        this.taskConfig = new GenericStorageSourceTaskConfig(props);
        this.config = this.createConfig(props);
        this.storage = this.createStorage();
        this.devNullTopic =
                ((StorageSourceConnectorConfig) ((Object) this.config)).getParseErrorTopicPrefix()
                        + "-"
                        + this.connectorName();
        this.doStart(this.context);
    }

    public void doStart(SourceTaskContext context) {
        if (!this.storage.bucketExists()) {
            throw new ConnectException("Bucket does not exist.");
        }
        this.taskId =
                StorageSourceConnectorConfig.generateFullTaskId(
                        this.connectorName(),
                        ((StorageSourceConnectorConfig) ((Object) this.config)).taskId());
        this.offsetStorageReader = context.offsetStorageReader();
        this.earliestTimestamp = Instant.parse(this.taskConfig.getString("earliest"));
        this.files =
                OffsetsUtil.groupByTimestamp(
                        this.fileListConverter.convertToMetadata(
                                this.taskConfig.getString("files")));
        this.completedObjects = new ArrayList<StorageObjectMetadata>();
        this.sourceReader =
                new StorageObjectSourceReader(
                        (StorageSourceConnectorConfig) ((Object) this.config),
                        this.fileListConverter);
        this.topicMapper =
                new RegexListTopicMapper((StorageSourceConnectorConfig) ((Object) this.config));
        Map<Map<String, String>, Map<String, Object>> offsets = this.checkOffsets();
        Set<StorageObjectMetadata> completedFiles =
                OffsetsUtil.completed(offsets, this.fileListConverter);
        TreeMap<Instant, List<StorageObjectMetadata>> completed =
                OffsetsUtil.groupByTimestamp(completedFiles);
        OffsetsUtil.removeCompleted(this.files, completed);
        this.completedObjects.addAll(
                OffsetsUtil.completedByTask(offsets, this.taskId, this.fileListConverter).stream()
                        .filter(
                                file ->
                                        this.earliestTimestamp == Instant.MIN
                                                || !file.creationTime()
                                                .isBefore(this.earliestTimestamp))
                        .collect(Collectors.toList()));
        log.info(
                "Finished task startup and will process {} files. Task id: {}",
                (Object) this.files.size(),
                (Object) this.taskId);
    }

    Map<Map<String, String>, Map<String, Object>> checkOffsets() {
        log.debug("Checking for updated offsets");
        Map<Map<String, String>, Map<String, Object>> offsets =
                OffsetsUtil.readSourceOffsets(this.connectorName(), 1, this.offsetStorageReader);
        return offsets;
    }

    public List<SourceRecord> poll() {
        if (this.files.isEmpty()) {
            log.info("Task {} has no files assigned to it.", (Object) this.taskId);
            Utils.sleep((long) 1000L);
            return null;
        }
        Instant nextTimestamp = this.files.firstEntry().getKey();
        if (this.currentTimestamp.isBefore(nextTimestamp)) {
            this.currentTimestamp = nextTimestamp;
            this.currentBatch = this.files.firstEntry().getValue();
            this.currentIndex = this.currentBatch.listIterator();
            this.currentObjectMetadata = this.currentIndex.next();
        }
        String fileKey = this.currentObjectMetadata.filePath();
        if (Objects.isNull(this.currentObject)
                || Objects.isNull(this.currentObject.getKey())
                || !this.currentObject.getKey().equals(fileKey)) {
            if (!Objects.isNull(this.currentObject)) {
                this.currentObject.close();
            }
            this.currentObject = this.storage.getStorageObject(fileKey);
            if (!Objects.isNull(this.currentObject)) {
                this.currentObjectMetadata.setSize(this.currentObject.getContentLength());
                this.currentObjectMetadata.setLastModifiedTime(
                        this.currentObject.getLastModifiedTime());
            }
            this.fileOffset.put(fileKey, new FileOffset(fileKey, 0L, false));
        }
        FileOffset currentFileOffset = this.fileOffset.get(fileKey);
        log.debug(
                "Begin processing of records from file {} with timestamp {}. Task id: {}",
                new Object[]{fileKey, this.currentTimestamp, this.taskId});
        long offset = currentFileOffset.offset();
        String topic =
                this.topicMapper
                        .map(fileKey)
                        .orElseThrow(
                                () ->
                                        new ConnectException(
                                                "Could not get topic and partition for file: "
                                                        + fileKey));
        GenericOffset sourceOffset =
                new GenericOffset(this.earliestTimestamp, this.completedObjects);
        ArrayList<SourceRecord> records = new ArrayList<SourceRecord>();
        boolean eof = false;
        for (int i = 0;
            i < ((StorageSourceConnectorConfig) ((Object) this.config)).getRecordBatchMaxSize();
            ++i) {
            SourceRecordOffset sro =
                    this.sourceReader.nextGenericRecord(
                            this.currentObject,
                            this.currentObjectMetadata,
                            offset,
                            topic,
                            null,
                            this.taskId,
                            sourceOffset,
                            this.devNullTopic);
            offset = sro.getOffset();
            log.trace(
                    "Extracted record from {} and updated offset to {}. Task id: {}",
                    new Object[]{fileKey, offset, this.taskId});
            if (sro.getRecord() != null) {
                records.add(sro.getRecord());
            }
            if (!sro.isEof()) continue;
            log.debug(
                    "Finished processing file {}. Task id: {}",
                    (Object) fileKey,
                    (Object) this.taskId);
            if (!Objects.isNull(this.currentObject)) {
                this.currentObject.close();
            }
            eof = true;
            if (this.currentIndex.hasNext()) {
                this.currentObjectMetadata = this.currentIndex.next();
                break;
            }
            this.files.pollFirstEntry();
            break;
        }
        this.fileOffset.put(fileKey, new FileOffset(fileKey, offset, eof));
        log.info(
                "Sourced records {} from file {} with timestamp {}, offset {} and eof {}. Task id:"
                        + " {}",
                new Object[]{
                        records.size(), fileKey, this.currentTimestamp, offset, eof, this.taskId
                });
        return records.isEmpty() ? null : records;
    }

    public void stop() {
        log.info("Stopping source connector task. Task id: {}", (Object) this.taskId);
        if (this.storage != null) {
            this.storage.close();
        }
    }

    protected StorageSourceConnectorConfig config() {
        return this.config;
    }

    private String connectorName() {
        return (String) this.config.originalsStrings().get("name");
    }
}
