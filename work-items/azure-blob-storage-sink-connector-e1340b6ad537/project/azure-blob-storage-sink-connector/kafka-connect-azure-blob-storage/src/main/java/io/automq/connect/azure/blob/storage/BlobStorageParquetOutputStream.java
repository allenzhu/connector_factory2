package io.automq.connect.azure.blob.storage;

import com.microsoft.azure.storage.blob.ContainerURL;
import com.microsoft.rest.v2.http.HttpPipeline;
import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import java.io.IOException;

public class BlobStorageParquetOutputStream extends BlobStorageOutputStream {
    private volatile boolean commit = false;

    public BlobStorageParquetOutputStream(
        String key,
        AzureBlobStorageSinkConnectorConfig conf,
        ContainerURL container,
        HttpPipeline pipeline
    ) {
        super(key, conf, container, pipeline);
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
