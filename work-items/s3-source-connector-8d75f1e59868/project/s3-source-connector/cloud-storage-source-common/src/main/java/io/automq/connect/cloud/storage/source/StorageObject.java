package io.automq.connect.cloud.storage.source;

import java.io.InputStream;
import java.time.Instant;

public interface StorageObject {
    public String getKey();

    public InputStream getObjectContent();

    public long getContentLength();

    public Object getObjectMetadata();

    public default Instant getLastModifiedTime() {
        return null;
    }

    public void close();
}
