package io.automq.connect.s3.format.bytearray;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.format.CloudStorageByteArrayFormat;

public class ByteArrayFormat extends CloudStorageByteArrayFormat {
    public ByteArrayFormat(StorageSourceConnectorConfig config) {
        super(config);
    }
}
