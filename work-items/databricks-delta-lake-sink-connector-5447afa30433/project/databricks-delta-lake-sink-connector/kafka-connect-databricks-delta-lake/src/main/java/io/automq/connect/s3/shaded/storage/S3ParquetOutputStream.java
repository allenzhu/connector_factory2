package io.automq.connect.s3.shaded.storage;

import com.amazonaws.services.s3.AmazonS3;
import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import java.io.IOException;

public class S3ParquetOutputStream extends S3OutputStream {
    private volatile boolean commit = false;

    public S3ParquetOutputStream(String key, S3SinkConnectorConfig conf, AmazonS3 s3) {
        super(key, conf, s3);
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
