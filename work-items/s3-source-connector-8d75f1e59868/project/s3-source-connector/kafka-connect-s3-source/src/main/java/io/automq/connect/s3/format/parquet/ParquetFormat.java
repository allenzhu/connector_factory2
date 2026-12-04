package io.automq.connect.s3.format.parquet;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.parquet.format.CloudStorageParquetFormat;

public class ParquetFormat extends CloudStorageParquetFormat {
    public ParquetFormat(StorageSourceConnectorConfig config) {
        super(config);
    }
}
