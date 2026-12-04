package io.automq.connect.s3.format.avro;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.format.CloudStorageAvroFormat;

public class AvroFormat extends CloudStorageAvroFormat {
    public AvroFormat(StorageSourceConnectorConfig config) {
        super(config);
    }
}
