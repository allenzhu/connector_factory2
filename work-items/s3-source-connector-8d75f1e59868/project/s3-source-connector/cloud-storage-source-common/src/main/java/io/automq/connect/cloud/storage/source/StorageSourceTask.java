package io.automq.connect.cloud.storage.source;

import io.automq.connect.cloud.storage.source.util.FileOffset;
import io.automq.connect.cloud.storage.source.util.SourceRecordOffset;
import io.automq.connect.cloud.storage.source.util.StorageObjectSourceReader;
import io.automq.connect.storage.partitioner.Partitioner;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public abstract class StorageSourceTask<C extends StorageSourceConnectorConfig> extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(StorageSourceTask.class);
    private static final String EOF = "eof";
    private static final String FILE_OFFSET = "fileOffset";
    private static final String LAST_FILE_READ = "lastFileRead";
    protected C config;
    private int activeFolderIndex;
    private List<String> folders;
    private Map<String, FileOffset> fileOffset;
    protected Partitioner partitioner;
    protected SourceStorage storage;
    private StorageObject currentObject;
    private StorageObjectSourceReader sourceReader;

    public StorageSourceTask() {
    }

    protected StorageSourceTask(Map<String, String> props, SourceStorage sourceStorage) {
        this.activeFolderIndex = 0;
        this.config = this.createConfig(props);
        this.folders = this.config.getList("folders");
        this.fileOffset = new HashMap<String, FileOffset>();
        this.partitioner =
                ((StorageSourceConnectorConfig) ((Object) this.config))
                        .getPartitioner(sourceStorage);
        this.storage = sourceStorage;
        this.sourceReader =
                new StorageObjectSourceReader(
                        (StorageSourceConnectorConfig) ((Object) this.config));
    }

    protected abstract C createConfig(Map<String, String> var1);

    protected abstract SourceStorage createStorage();

    public void start(Map<String, String> props) {
        this.activeFolderIndex = 0;
        this.config = this.createConfig(props);
        this.folders = this.config.getList("folders");
        this.fileOffset = new HashMap<String, FileOffset>();
        this.storage = this.createStorage();
        this.partitioner =
                ((StorageSourceConnectorConfig) ((Object) this.config))
                        .getPartitioner(this.storage);
        this.sourceReader =
                new StorageObjectSourceReader(
                        (StorageSourceConnectorConfig) ((Object) this.config));
        log.info(
                "Starting storage source connector task using partitioner {}",
                (Object) this.partitioner.getClass().getName());
        this.doStart(this.context);
    }

    public void doStart(SourceTaskContext context) {
        if (!this.storage.bucketExists()) {
            throw new ConnectException("Bucket does not exist.");
        }
        for (String folder : this.folders) {
            Object maybeFileName;
            OffsetStorageReader offsetStorageReader = context.offsetStorageReader();
            Map offset =
                    offsetStorageReader.offset(
                            StorageObjectSourceReader.buildSourcePartition(folder));
            if (Objects.isNull(offset)
                    || Objects.isNull(maybeFileName = offset.get(LAST_FILE_READ))) continue;
            String filename = String.valueOf(maybeFileName);
            long objOffset = Long.parseLong(String.valueOf(offset.get(FILE_OFFSET)));
            boolean eof = Boolean.parseBoolean(String.valueOf(offset.get(EOF)));
            log.debug(
                    "Restoring offset for file {} with offset {}",
                    (Object) filename,
                    (Object) objOffset);
            this.fileOffset.put(folder, new FileOffset(filename, objOffset, eof));
        }
    }

    public List<SourceRecord> poll() {
        long waitTimeAfterScan = TimeUnit.SECONDS.toMillis(5L);
        log.trace(
                "Beginning poll for new objects and activeFolderIndex is at {}",
                (Object) this.activeFolderIndex);
        String folder = this.folders.get(this.activeFolderIndex);
        if (this.currentObject == null) {
            FileOffset checkFileOffset;
            Optional<StorageObject> candidateObject;
            int foldersInspected = 0;
            do {
                folder = this.folders.get(this.activeFolderIndex);
                checkFileOffset = this.fileOffset.getOrDefault(folder, FileOffset.emptyOffset());
                log.trace(
                        "Checking for files in folder {} with offset {}",
                        (Object) folder,
                        (Object) checkFileOffset);
                candidateObject = this.moveToNextObjectToProcess(folder, checkFileOffset);
                this.updateActivefolderIndex(candidateObject);
            } while (!candidateObject.isPresent() && ++foldersInspected < this.folders.size());
            if (candidateObject.isPresent()) {
                this.currentObject = candidateObject.get();
                log.debug(
                        "Will process file {} from offset {}",
                        (Object) this.currentObject.getKey(),
                        (Object) checkFileOffset.offset());
            } else {
                log.info("No new files ready after scan task assigned folders");
                try {
                    Thread.sleep(waitTimeAfterScan);
                } catch (InterruptedException interruptedException) {
                    // empty catch block
                }
                return null;
            }
        }
        long offset = this.fileOffset.get(folder).offset();
        boolean eof = false;
        String currentFileName = this.currentObject.getKey();
        log.debug("Begin extraction from {}", (Object) currentFileName);
        ArrayList<SourceRecord> records = new ArrayList<SourceRecord>();
        for (int i = 0;
            i < ((StorageSourceConnectorConfig) ((Object) this.config)).getRecordBatchMaxSize();
            ++i) {
            SourceRecordOffset sourceOffset =
                    this.sourceReader.nextRecord(this.currentObject, folder, offset);
            offset = sourceOffset.getOffset();
            log.trace(
                    "Extracted record from {} and updated offset to {}",
                    (Object) currentFileName,
                    (Object) offset);
            if (sourceOffset.getRecord() != null) {
                records.add(sourceOffset.getRecord());
            }
            if (!sourceOffset.isEof()) continue;
            log.debug("Finished processing file {}", (Object) currentFileName);
            this.currentObject.close();
            this.currentObject = null;
            eof = true;
            ++this.activeFolderIndex;
            this.activeFolderIndex %= this.folders.size();
            break;
        }
        this.fileOffset.replace(folder, new FileOffset(currentFileName, offset, eof));
        log.debug("Extracted {} records", (Object) records.size());
        return records.size() > 0 ? records : null;
    }

    protected StorageSourceConnectorConfig config() {
        return this.config;
    }

    private Optional<StorageObject> moveToNextObjectToProcess(
            String folder, FileOffset currentFileOffset) {
        if (currentFileOffset.filename() != null && !currentFileOffset.eof()) {
            log.info(
                    "Continue processing of file after restart at offset: {}",
                    (Object) currentFileOffset.offset());
            StorageObject storageObject =
                    this.storage.getStorageObject(currentFileOffset.filename());
            if (storageObject == null) {
                this.sourceReader.nextRecord(storageObject, folder, currentFileOffset.offset());
                return Optional.empty();
            }
            this.sourceReader.skip(storageObject, currentFileOffset.offset());
            this.fileOffset.put(folder, new FileOffset(currentFileOffset));
            return Optional.of(storageObject);
        }
        String nextObject =
                this.partitioner.getNextObjectName(folder, currentFileOffset.filename());
        if (nextObject.isEmpty()) {
            return Optional.empty();
        }
        log.debug("Obtained new file to process  {}", (Object) nextObject);
        this.fileOffset.put(folder, new FileOffset(nextObject, 0L, false));
        return Optional.of(this.storage.open(nextObject));
    }

    void updateActivefolderIndex(Optional<StorageObject> candidateObject) {
        if (!candidateObject.isPresent()) {
            ++this.activeFolderIndex;
            this.activeFolderIndex %= this.folders.size();
            log.trace("activeFolderIndex is incremented to {}", (Object) this.activeFolderIndex);
        }
    }

    public void stop() {
        log.info("Stopping storage source connector");
        this.storage.close();
    }
}
