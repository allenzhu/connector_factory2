package io.automq.connect.cloud.storage.errorhandler;

import java.io.Serializable;

public class RecordCoordinates implements Serializable {
    private final String storagePartition;
    private final long startOffset;
    private final long endOffset;

    public RecordCoordinates(String storagePartition, long startOffset, long endOffset) {
        this.storagePartition = storagePartition;
        this.startOffset = startOffset;
        this.endOffset = endOffset;
    }

    public String getStoragePartition() {
        return this.storagePartition;
    }

    public long getStartOffset() {
        return this.startOffset;
    }

    public long getEndOffset() {
        return this.endOffset;
    }

    public String toString() {
        return "RecordCoordinates [storagePartition="
            + this.storagePartition
            + ", startOffset="
            + this.startOffset
            + ", endOffset="
            + this.endOffset
            + "]";
    }
}
