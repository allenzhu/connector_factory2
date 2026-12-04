package io.automq.connect.cloud.storage.source;

import java.io.Closeable;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public interface SourceStorage extends Closeable {
    public static final String GZIP_EXTENSION = ".gz";

    public String getFirstObjectKey(String var1);

    public String getNextObjectKey(String var1, String var2, String var3);

    public List<String> getObjects(String var1);

    public Map<Instant, List<StorageObjectMetadata>> getObjectMetadata(
        String var1, long var2, long var4, AtomicReference<String> var6);

    public List<String> getPartitions();

    public Map<Instant, List<StorageObjectMetadata>> listObjectsFromRootDirectory(
        String var1, long var2, long var4, AtomicReference<String> var6);

    public List<String> listFoldersGenericMode(String var1, int var2);

    public List<String> listFolders(String var1, int var2);

    public StorageObject getStorageObject(String var1);

    public List<StorageObject> getListOfStorageObjects(String var1);

    public boolean exists(String var1);

    public boolean bucketExists();

    public StorageObject open(String var1);

    @Override
    public default void close() {
    }

    public default boolean isValidExtension(
        String storageObjectName, StorageSourceConnectorConfig config) {
        if (config.getExtension().equals(".json")
            || config.getExtension().equals(config.getByteArrayExtension())) {
            return storageObjectName.endsWith(config.getExtension())
                || storageObjectName.endsWith(config.getExtension() + GZIP_EXTENSION);
        }
        return storageObjectName.endsWith(config.getExtension());
    }
}
