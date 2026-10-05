package io.automq.connect.s3.format.string;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.format.CloudStorageStringFormat;

public class StringFormat extends CloudStorageStringFormat {
    public StringFormat(StorageSourceConnectorConfig config) {
        super(config);
    }
}
