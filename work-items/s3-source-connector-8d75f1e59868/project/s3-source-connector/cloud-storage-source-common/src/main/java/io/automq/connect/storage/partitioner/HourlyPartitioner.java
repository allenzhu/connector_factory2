package io.automq.connect.storage.partitioner;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

public class HourlyPartitioner extends TimeBasedPartitioner {
    public static final String HOURLY_PATH_FORMAT = "'year'=YYYY%s'month'=MM%s'day'=dd%s'hour'=HH";

    public HourlyPartitioner(StorageSourceConnectorConfig config, SourceStorage storage) {
        super(HourlyPartitioner.setPathFormat(config), storage);
    }

    private static StorageSourceConnectorConfig setPathFormat(StorageSourceConnectorConfig config) {
        config.setPathFormat(
            String.format(
                HOURLY_PATH_FORMAT,
                config.getDirectoryDelimiter(),
                config.getDirectoryDelimiter(),
                config.getDirectoryDelimiter()));
        return config;
    }
}
