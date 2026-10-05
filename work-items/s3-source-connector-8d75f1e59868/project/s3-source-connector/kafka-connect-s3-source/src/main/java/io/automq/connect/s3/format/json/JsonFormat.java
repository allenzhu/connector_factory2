package io.automq.connect.s3.format.json;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.format.CloudStorageJsonFormat;

public class JsonFormat extends CloudStorageJsonFormat {
    public JsonFormat(StorageSourceConnectorConfig config) {
        super(config);
    }
}
