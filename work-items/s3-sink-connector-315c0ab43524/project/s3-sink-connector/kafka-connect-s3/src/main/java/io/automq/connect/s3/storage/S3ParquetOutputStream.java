package io.automq.connect.s3.storage;

import io.automq.connect.s3.S3SinkConnectorConfig;

import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;

public class S3ParquetOutputStream extends S3OutputStream {

    private volatile boolean commit;

    public S3ParquetOutputStream(String key, S3SinkConnectorConfig conf, S3Client s3Client) {
        super(key, conf, s3Client);
        commit = false;
    }

    @Override
    public void close() throws IOException {
        if (commit) {
            super.commit();
            commit = false;
        } else {
            super.close();
        }
    }

    public void setCommit() {
        commit = true;
    }
}
