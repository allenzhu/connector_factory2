package io.automq.connect.cloud.storage.source;

import io.automq.connect.cloud.storage.source.util.FileListConverter;
import io.automq.connect.utils.Strings;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceConnectorContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public abstract class GenericStorageSourceConnector<C extends StorageSourceConnectorConfig>
        implements StorageSourceConnector {
    public static final String TASK_ID_CONFIG_NAME = "task.id";
    private static final int BUCKET_SCAN_PROGRESS_LOG_INTERVAL = 50;
    private static Logger log = LoggerFactory.getLogger(GenericStorageSourceConnector.class);
    private static final long MAX_SHUTDOWN_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(10L);
    private static long MONITORING_THREAD_INTERVAL_MS_DEFAULT = TimeUnit.SECONDS.toMillis(5L);
    private volatile boolean isConnectorRunning;
    protected C config;
    protected SourceConnectorContext context;
    protected String connectorName;
    protected String firstTaskId;
    protected int maxTasks;
    private ScheduledExecutorService checkReconfigExecutor;
    protected ExecutorService bucketScanExecutorService;
    protected SourceStorage storage;
    private OffsetStorageReader offsetStorageReader;
    private TreeMap<Instant, List<StorageObjectMetadata>> files;
    private static final int MAX_RETRIES = 5;
    private static final long INITIAL_BACKOFF_DELAY = 500L;
    private static final double BACKOFF_MULTIPLIER = 2.0;
    private volatile boolean shutdown;
    protected FileListConverter fileListConverter;
    protected Instant earliestIncompleteOffset;
    protected volatile Instant computedEarliestOffset;
    protected volatile boolean fileProcessingInProgress;
    protected volatile boolean taskReconfigInProgress;
    protected volatile List<List<StorageObjectMetadata>> taskToFileAssignments;
    protected TaskOffsetTrackerListener listener;
    protected long monitoringThreadIntervalMs;
    protected Long bucketPollInterval;
    protected Long latestBucketScanTime;
    private ConcurrentSkipListSet<Instant> uniqueTimestampPerScan;

    public GenericStorageSourceConnector() {
        this(new FileListConverter(), null);
    }

    protected GenericStorageSourceConnector(
            FileListConverter fileListConverter, SourceStorage storage) {
        this.fileListConverter = fileListConverter;
        this.storage = storage;
        this.shutdown = false;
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
        this.connectorName = map.get("name");
        this.firstTaskId = StorageSourceConnectorConfig.generateFullTaskId(this.connectorName, 0);
        this.maxTasks = Integer.parseInt(map.get("tasks.max"));
        this.files = new TreeMap();
        this.taskToFileAssignments = new ArrayList<List<StorageObjectMetadata>>();
        this.listener = new TaskOffsetTrackerListener();
        this.computedEarliestOffset = this.earliestIncompleteOffset = this.getStartingTimestamp();
        this.monitoringThreadIntervalMs = MONITORING_THREAD_INTERVAL_MS_DEFAULT;
        this.bucketPollInterval =
                ((StorageSourceConnectorConfig) ((Object) this.config)).getPollInterval();
        this.latestBucketScanTime = null;
        this.bucketScanExecutorService =
                Executors.newFixedThreadPool(
                        ((StorageSourceConnectorConfig) ((Object) this.config))
                                .getBucketScanExecutorThread());
        this.taskReconfigInProgress = false;
        log.info(
                "Bucket scanning mode: {}",
                (Object)
                        (((StorageSourceConnectorConfig) ((Object) this.config))
                                .isBucketScanParallelEnabled()
                                ? "parallel"
                                : "sequential"));
        this.doStart();
        log.info("Connector {} successfully started ", (Object) this.connectorName);
    }

    protected void doStart() {
        this.offsetStorageReader = this.context().offsetStorageReader();
        this.isConnectorRunning = true;
        this.updateOffsetProgress();
        this.startMonitoringThread();
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        ArrayList<Map<String, String>> configs = new ArrayList<Map<String, String>>();
        List<String> fileGroups = this.distributeFilesToTasks(maxTasks);
        for (int i = 0; i < fileGroups.size(); ++i) {
            String filesConfig = fileGroups.get(i);
            HashMap<String, String> taskProps =
                    new HashMap<String, String>(this.config.originalsStrings());
            taskProps.put(TASK_ID_CONFIG_NAME, Integer.toString(i));
            taskProps.put("earliest", this.earliestIncompleteOffset.toString());
            taskProps.put("files", Strings.isNullOrEmpty((String) filesConfig) ? "" : filesConfig);
            configs.add(taskProps);
        }
        this.taskReconfigInProgress = false;
        return configs;
    }

    @Override
    public void stop() {
        log.info("Shutting down source connector.");
        if (this.isConnectorRunning) {
            this.isConnectorRunning = false;
        }
        if (this.checkReconfigExecutor != null) {
            log.info("Stopping monitoring thread");
            try {
                this.shutdown = true;
                this.checkReconfigExecutor.shutdownNow();
                boolean stopped =
                        this.checkReconfigExecutor.awaitTermination(
                                MAX_SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                log.info(
                        "Monitoring thread {}",
                        (Object) (stopped ? "is stopped" : "did not stop in time"));
            } catch (InterruptedException e) {
                log.error("Was interrupted during shutdown.", (Throwable) e);
            }
        }
        if (this.bucketScanExecutorService != null) {
            this.bucketScanExecutorService.shutdown();
        }
        if (this.storage != null) {
            this.storage.close();
        }
    }

    List<String> distributeFilesToTasks(int numTasks) {
        log.debug("Old Task to file assignment size : {}", (Object) this.assignedFiles().size());
        this.assignedFiles()
                .forEach(som -> log.debug("Old files are : {}", (Object) som.filePath()));
        this.taskToFileAssignments.clear();
        for (int i = 0; i < numTasks; ++i) {
            this.taskToFileAssignments.add(new ArrayList());
        }
        if (this.fileProcessingInProgress && !this.taskReconfigInProgress) {
            log.info("Task offset tracker thread in progress, returning empty file assignments.");
            return this.convertFileGroupsToFileNames(this.taskToFileAssignments);
        }
        Iterator<List<StorageObjectMetadata>> it = this.files.values().iterator();
        boolean batchLimitReached = false;
        int i = 0;
        block1:
        while (it.hasNext() && !batchLimitReached) {
            for (StorageObjectMetadata o : it.next()) {
                this.taskToFileAssignments.get(i++ % numTasks).add(o);
                if (this.taskToFileAssignments.get(this.taskToFileAssignments.size() - 1).size()
                        < ((StorageSourceConnectorConfig) ((Object) this.config))
                        .getTaskBatchSize()) continue;
                batchLimitReached = true;
                continue block1;
            }
        }
        this.assignedFiles()
                .forEach(som -> log.debug("New Files assigned are : {}", (Object) som.filePath()));
        return this.convertFileGroupsToFileNames(this.taskToFileAssignments);
    }

    List<String> convertFileGroupsToFileNames(List<List<StorageObjectMetadata>> fileGroups) {
        return fileGroups.stream()
                .map(this.fileListConverter::convertFromMetadata)
                .collect(Collectors.toList());
    }

    private boolean shouldScanAndSortBucket(Long currentTime) {
        return this.latestBucketScanTime == null
                || currentTime >= this.latestBucketScanTime + this.bucketPollInterval;
    }

    void scanAndSortBucket() {
        Long currentTime = Instant.now().toEpochMilli();
        if (!this.shouldScanAndSortBucket(currentTime)) {
            return;
        }
        this.latestBucketScanTime = currentTime;
        log.debug("Begin scan and load of bucket into memory.");
        this.files.clear();
        if (((StorageSourceConnectorConfig) ((Object) this.config)).isBucketScanParallelEnabled()) {
            this.performParallelScan(currentTime);
        } else {
            this.performSequentialScan(currentTime);
        }
        log.info(
                "Finished loading of bucket containing {} files and {} file timestamps.",
                (Object) this.numStorageObjects(),
                (Object) this.files.size());
        log.info(
                "Current timestamp offset is {}. Files with a creation time before the timestamp ,"
                        + " and also files that aren't mapped by `topics.regex.list` {}, were not"
                        + " loaded into the bucket and will not be sourced.",
                (Object) this.earliestIncompleteOffset,
                (Object)
                        ((StorageSourceConnectorConfig) ((Object) this.config))
                                .getTopicRegexList()
                                .toString());
    }

    private void performParallelScan(long currentTime) {
        this.uniqueTimestampPerScan = new ConcurrentSkipListSet();
        ArrayList<Future<Map>> futures = new ArrayList<Future<Map>>();
        List<String> folders =
                this.storage.listFoldersGenericMode(
                        ((StorageSourceConnectorConfig) ((Object) this.config)).getTopicsDir(), 1);
        log.trace(
                "{} folders detected under {} root directory",
                (Object) folders.size(),
                (Object) ((StorageSourceConnectorConfig) ((Object) this.config)).getTopicsDir());
        folders.add(((StorageSourceConnectorConfig) ((Object) this.config)).getTopicsDir());
        for (String folder : folders) {
            Future<Map> future =
                    folder.equals(
                            ((StorageSourceConnectorConfig) ((Object) this.config))
                                    .getTopicsDir())
                            ? this.bucketScanExecutorService.submit(
                            () -> this.listObjectsInFolder(folder, false, currentTime))
                            : this.bucketScanExecutorService.submit(
                            () -> this.listObjectsInFolder(folder, true, currentTime));
            futures.add(future);
        }
        for (Future future : futures) {
            try {
                Map batch = (Map) future.get();
                AtomicInteger totalFiles = this.addBatchToAllFiles(batch);
                log.trace("Total object scanned : {}", (Object) totalFiles.get());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        this.uniqueTimestampPerScan.clear();
    }

    private void performSequentialScan(long currentTime) {
        int pageCounter = 1;
        AtomicReference<String> nextToken = new AtomicReference<String>();
        int retries = 0;
        do {
            try {
                log.debug("Getting page {} from bucket.", (Object) pageCounter);
                Map<Instant, List<StorageObjectMetadata>> currentBatch =
                        this.storage.getObjectMetadata(
                                ((StorageSourceConnectorConfig) ((Object) this.config))
                                        .getTopicsDir(),
                                this.earliestIncompleteOffset.toEpochMilli(),
                                currentTime,
                                nextToken);
                if (((StorageSourceConnectorConfig) ((Object) this.config))
                        .getBucketListingMaxObjectsThreshold()
                        != -1
                        && this.files.size() + currentBatch.size()
                        > ((StorageSourceConnectorConfig) ((Object) this.config))
                        .getBucketListingMaxObjectsThreshold()) {
                    retries = 5;
                    throw new ConnectException(
                            String.format(
                                    "Number of files in bucket exceeded specified bucket size limit"
                                            + " %d. Attempted to list %d files.",
                                    ((StorageSourceConnectorConfig) ((Object) this.config))
                                            .getBucketListingMaxObjectsThreshold(),
                                    this.files.size() + currentBatch.size()));
                }
                this.addBatchToAllFiles(currentBatch);
                if (log.isDebugEnabled()) {
                    log.debug(
                            "Added {} files from bucket into memory in page {}.",
                            (Object) currentBatch.size(),
                            (Object) pageCounter);
                } else if (pageCounter % 50 == 0) {
                    log.info(
                            "Added {} pages of files from bucket into memory.",
                            (Object) pageCounter);
                }
                ++pageCounter;
            } catch (Exception exception) {
                if (retries >= 4) {
                    log.error("Exhausted retries after retrying for {} times.", retries, exception);
                    throw exception;
                }
                this.retryAfterBackoffDelay(++retries);
            }
        } while (nextToken.get() != null && !this.shutdown);
    }

    private Map<Instant, List<StorageObjectMetadata>> listObjectsInFolder(
            String path, boolean recursiveScan, long scanStartTime) {
        log.trace("Scanning path {} with recursiveScan {}", (Object) path, (Object) recursiveScan);
        AtomicReference<String> nextToken = new AtomicReference<String>();
        int retries = 0;
        int pageCounter = 1;
        AtomicInteger size = new AtomicInteger(0);
        HashMap<Instant, List<StorageObjectMetadata>> folderObjects =
                new HashMap<Instant, List<StorageObjectMetadata>>();
        do {
            try {
                Map<Instant, List<StorageObjectMetadata>> currentBatch =
                        recursiveScan
                                ? this.storage.getObjectMetadata(
                                path,
                                this.earliestIncompleteOffset.toEpochMilli(),
                                scanStartTime,
                                nextToken)
                                : this.storage.listObjectsFromRootDirectory(
                                path,
                                this.earliestIncompleteOffset.toEpochMilli(),
                                scanStartTime,
                                nextToken);
                size.addAndGet(this.addBatchToFolderObject(currentBatch, folderObjects).get());
                this.addToFilesTimestamp(currentBatch.keySet());
                currentBatch.clear();
                if (((StorageSourceConnectorConfig) ((Object) this.config))
                        .getBucketListingMaxObjectsThreshold()
                        != -1
                        && this.uniqueTimestampPerScan.size()
                        > ((StorageSourceConnectorConfig) ((Object) this.config))
                        .getBucketListingMaxObjectsThreshold()) {
                    retries = 5;
                    throw new ConnectException(
                            String.format(
                                    "Number of files in bucket exceeded specified bucket sizelimit"
                                            + " %d. Attempted to list %d files.",
                                    ((StorageSourceConnectorConfig) ((Object) this.config))
                                            .getBucketListingMaxObjectsThreshold(),
                                    this.uniqueTimestampPerScan.size()));
                }
                if (pageCounter % 50 == 0 || nextToken.get() == null) {
                    log.info("Added {} files from {} folder", (Object) size, (Object) path);
                }
                ++pageCounter;
            } catch (Exception exception) {
                if (retries >= 4) {
                    log.error("Exhausted retries after retrying for {} times.", retries, exception);
                    throw exception;
                }
                this.retryAfterBackoffDelay(++retries);
            }
        } while (nextToken.get() != null && !this.shutdown);
        return folderObjects;
    }

    private void addToFilesTimestamp(Set<Instant> timestamps) {
        this.uniqueTimestampPerScan.addAll(timestamps);
    }

    private AtomicInteger addBatchToFolderObject(
            Map<Instant, List<StorageObjectMetadata>> currentBatch,
            Map<Instant, List<StorageObjectMetadata>> folderObjects) {
        AtomicInteger size = new AtomicInteger();
        currentBatch.forEach(
                (timestamp, additionalFiles) -> {
                    size.addAndGet(additionalFiles.size());
                    List existing = (List) folderObjects.get(timestamp);
                    if (existing != null) {
                        ArrayList merged = new ArrayList(existing);
                        merged.addAll(additionalFiles);
                        folderObjects.put((Instant) timestamp, merged);
                    } else {
                        folderObjects.put(
                                (Instant) timestamp, (List<StorageObjectMetadata>) additionalFiles);
                    }
                });
        return size;
    }

    private void retryAfterBackoffDelay(int retries) {
        long backoffDelay = GenericStorageSourceConnector.calculateBackoffDelay(retries);
        log.info(
                "Backing off for {} ms before retrying {}x times",
                (Object) backoffDelay,
                (Object) retries);
        try {
            TimeUnit.MILLISECONDS.sleep(backoffDelay);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static long calculateBackoffDelay(int retries) {
        return (long) (500.0 * Math.pow(2.0, retries));
    }

    private void startMonitoringThread() {
        this.checkReconfigExecutor = Executors.newSingleThreadScheduledExecutor();
        this.checkReconfigExecutor.scheduleAtFixedRate(
                this::trackTaskProgress,
                0L,
                this.monitoringThreadIntervalMs,
                TimeUnit.MILLISECONDS);
    }

    void trackTaskProgress() {
        this.listener.onTrackTaskProgress();
        if (!this.shallTrackTaskProgress()) {
            return;
        }
        log.info("Helper thread entered.");
        boolean shouldRequestTaskReconfig = false;
        try {
            this.fileProcessingInProgress = true;
            if (this.files.isEmpty()) {
                log.info("No more known files to process. Triggering a bucket scan for new files.");
                this.scanAndSortBucket();
                this.listener.onScanAndSortBucket();
                this.updateOffsetProgress();
                if (!this.files.isEmpty() && !this.shutdown) {
                    log.debug(
                            "New files were added after bucket was scanned. Requesting task"
                                    + " reconfiguration.");
                    shouldRequestTaskReconfig = true;
                }
            } else {
                log.info(
                        "File map was not empty and its size is {}. Checking offsets for progress.",
                        (Object) this.files.size());
                boolean allDone = this.updateOffsetProgress();
                if (!allDone || this.files.isEmpty()) {
                    log.info(
                            "File assignment has not been finished, or the bucket has been"
                                    + " completely sourced.");
                    return;
                }
                log.info(
                        "File assignment was completed and the file map has more files to process,"
                                + " requesting task reconfiguration.");
                shouldRequestTaskReconfig = true;
            }
        } catch (Exception e) {
            this.context.raiseError(e);
            throw e;
        } finally {
            this.fileProcessingInProgress = false;
            if (shouldRequestTaskReconfig) {
                this.taskReconfigInProgress = true;
                log.info(
                        "Helper thread determined reconfiguration should be requested. Requesting"
                                + " task reconfiguration.");
                this.context.requestTaskReconfiguration();
                this.listener.onRequestTaskReconfiguration();
            }
        }
    }

    protected AtomicInteger addBatchToAllFiles(
            Map<Instant, List<StorageObjectMetadata>> currentBatch) {
        AtomicInteger size = new AtomicInteger();
        currentBatch.forEach(
                (timestamp, additionalFiles) -> {
                    size.addAndGet(additionalFiles.size());
                    List<StorageObjectMetadata> existing = this.files.get(timestamp);
                    if (existing != null) {
                        ArrayList<StorageObjectMetadata> merged =
                                new ArrayList<StorageObjectMetadata>(existing);
                        merged.addAll((Collection<StorageObjectMetadata>) additionalFiles);
                        this.files.put((Instant) timestamp, (List<StorageObjectMetadata>) merged);
                    } else {
                        this.files.put(
                                (Instant) timestamp, (List<StorageObjectMetadata>) additionalFiles);
                    }
                });
        return size;
    }

    void truncateProcessedFiles() {
        if (this.files.isEmpty()) {
            return;
        }
        Instant earliest = this.files.firstKey();
        log.trace("Earliest entry in the bucket list has creation time: {}", (Object) earliest);
        if (earliest != null && !earliest.isAfter(this.earliestIncompleteOffset)) {
            log.trace(
                    "Removing processed files from file list containing {} files before {}.",
                    (Object) this.files.size(),
                    (Object) this.earliestIncompleteOffset);
            this.files =
                    new TreeMap<Instant, List<StorageObjectMetadata>>(
                            (SortedMap<Instant, List<StorageObjectMetadata>>)
                                    this.files.tailMap(this.earliestIncompleteOffset, true));
            log.trace(
                    "Removed processed files from file list and retaining {} files.",
                    (Object) this.files.size());
        }
    }

    Map<Map<String, String>, Map<String, Object>> readOffsets() {
        log.debug("Checking for updated offsets");
        Map<Map<String, String>, Map<String, Object>> offsets =
                OffsetsUtil.readSourceOffsets(
                        this.connectorName, this.maxTasks, this.offsetStorageReader);
        return offsets;
    }

    boolean updateOffsetProgress() {
        Instant latestPersistedTimestamp;
        if (this.shutdown) {
            return false;
        }
        log.debug("Reading and updating offsets to check for completed files.");
        Map<Map<String, String>, Map<String, Object>> offsets = this.readOffsets();
        Instant earliestLocal = OffsetsUtil.earliestOffset(this.files);
        Instant earliestPersisted = OffsetsUtil.earliestPersistedOffset(offsets, this.firstTaskId);
        this.computedEarliestOffset =
                earliestLocal.isAfter(earliestPersisted) ? earliestLocal : earliestPersisted;
        log.trace(
                "Earliest timestamp in bucket is {}, earliest timestamp in offsets is {}",
                (Object) earliestLocal,
                (Object) earliestPersisted);
        Instant instant =
                latestPersistedTimestamp =
                        this.files.isEmpty() ? this.getStartingTimestamp() : this.files.lastKey();
        if (this.earliestIncompleteOffset.isBefore(this.computedEarliestOffset)) {
            log.info(
                    "A new earliestIncompleteOffset is available, updating to to {}",
                    (Object) this.computedEarliestOffset);
            this.earliestIncompleteOffset = this.computedEarliestOffset;
            this.truncateProcessedFiles();
        }
        Set<StorageObjectMetadata> completedFiles =
                OffsetsUtil.completed(offsets, this.fileListConverter);
        log.trace(" Completed files size :: {}", (Object) completedFiles.size());
        completedFiles.forEach(f -> log.trace(" completedFiles are :: {}", (Object) f.filePath()));
        TreeMap<Instant, List<StorageObjectMetadata>> completed =
                OffsetsUtil.groupByTimestamp(completedFiles);
        OffsetsUtil.removeCompleted(this.files, completed);
        log.trace("Files size is {} after removing completed ones", (Object) this.files.size());
        if (this.files.isEmpty()
                && this.earliestIncompleteOffset.isBefore(latestPersistedTimestamp)) {
            log.info("Offsets indicate that bucket has been completely processed");
            log.info(
                    "Setting earliest incomplete timestamp as {}",
                    (Object) latestPersistedTimestamp);
            this.earliestIncompleteOffset = latestPersistedTimestamp;
        }
        if (this.assignedFiles().isEmpty() && !this.files.isEmpty()) {
            return true;
        }
        return !completedFiles.isEmpty() && completedFiles.containsAll(this.assignedFiles());
    }

    private int numStorageObjects() {
        return this.files.values().stream()
                .map(fileList -> fileList.size())
                .reduce(0, Integer::sum);
    }

    protected Set<StorageObjectMetadata> assignedFiles() {
        Set<StorageObjectMetadata> assignedFiles =
                this.taskToFileAssignments.stream()
                        .flatMap(Collection::stream)
                        .collect(Collectors.toSet());
        log.trace(" Assigned files size :: {}", (Object) assignedFiles.size());
        assignedFiles.forEach(f -> log.trace(" Assigned files are :: {}", (Object) f.filePath()));
        return assignedFiles;
    }

    protected void setFiles(List<StorageObjectMetadata> files) {
        this.files =
                files.stream()
                        .collect(
                                Collectors.toMap(
                                        StorageObjectMetadata::creationTime,
                                        Collections::singletonList,
                                        (existing, value) -> {
                                            List<StorageObjectMetadata> another = existing;
                                            if (another.size() == 1) {
                                                another = new ArrayList(existing);
                                            }
                                            another.addAll(value);
                                            return another;
                                        },
                                        TreeMap::new));
    }

    void setFiles(TreeMap<Instant, List<StorageObjectMetadata>> files) {
        this.files = files;
    }

    protected void setEarliestIncompleteOffset(StorageObjectMetadata file) {
        this.earliestIncompleteOffset = file.creationTime();
    }

    Instant getStartingTimestamp() {
        return Instant.ofEpochMilli(
                ((StorageSourceConnectorConfig) ((Object) this.config)).getStartingTimestamp());
    }

    protected void setOffsetStorageReader(OffsetStorageReader storageReader) {
        this.offsetStorageReader = storageReader;
    }

    TreeMap<Instant, List<StorageObjectMetadata>> getFiles() {
        return this.files;
    }

    boolean shallTrackTaskProgress() {
        if (this.fileProcessingInProgress || this.taskReconfigInProgress) {
            log.trace(
                    "trackTaskProgress monitoring thread, current thread id {} name {} ",
                    (Object) Thread.currentThread().getId(),
                    (Object) Thread.currentThread().getName());
            log.trace("Bucket scanning or taskReconfigInProgress is in progress...");
            return false;
        }
        return true;
    }
}
