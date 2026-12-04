package io.automq.connect.gcs.storage;

import com.google.cloud.storage.Storage;
import io.automq.connect.gcs.GcsSinkConnectorConfig;
import java.io.IOException;

public class GcsParquetOutputStream extends GcsOutputStream {
    private volatile boolean commit = false;

    public GcsParquetOutputStream(String key, GcsSinkConnectorConfig conf, Storage gcs) {
        super(key, conf, gcs);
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

    public void setCommit() {
        this.commit = true;
    }
}
