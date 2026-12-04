package io.automq.connect.s3.format.csv;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.format.CloudStorageCsvFormat;

public class CsvFormat extends CloudStorageCsvFormat {
    public CsvFormat(StorageSourceConnectorConfig config) {
        super(config);
    }
}
