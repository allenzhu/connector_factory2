package io.automq.connect.cloud.storage.source;

import java.time.Instant;
import java.util.List;

public class GenericOffset {
    public static final String EARLIEST_INCOMPLETE = "earliestIncomplete";
    public static final String COMPLETED_FILES = "completedFiles";
    public static final String RECORD_NUM = "recordNum";
    private final Instant timestamp;
    private final List<StorageObjectMetadata> completedObjects;

    public GenericOffset(Instant timestamp, List<StorageObjectMetadata> completedObjects) {
        this.timestamp = timestamp;
        this.completedObjects = completedObjects;
    }

    public Instant timestamp() {
        return this.timestamp;
    }

    public List<StorageObjectMetadata> completed() {
        return this.completedObjects;
    }
}
