package io.automq.connect.azure.blob.storage;

import com.microsoft.azure.storage.blob.ContainerURL;

import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;

import java.io.IOException;

public class BlobStorageParquetOutputStream extends BlobStorageOutputStream {
    private volatile boolean commit = false;

    public BlobStorageParquetOutputStream(
            String key, AzureBlobStorageSinkConnectorConfig conf, ContainerURL container) {
        super(key, conf, container);
    }

    @Override
    public void close() throws IOException {
        if (this.commit) {
            super.commit();
            this.commit = false;
        } else {
            super.close();
        }
    }

    @Override
    public void setCommit() {
        this.commit = true;
    }
}
