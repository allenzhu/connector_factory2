package io.automq.connect.storage.partitioner;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

public class DailyPartitioner extends TimeBasedPartitioner {
    public static final String DAILY_PATH_FORMAT = "'year'=YYYY%s'month'=MM%s'day'=dd";

    public DailyPartitioner(StorageSourceConnectorConfig config, SourceStorage storage) {
        super(DailyPartitioner.setPathFormat(config), storage);
    }

    private static StorageSourceConnectorConfig setPathFormat(StorageSourceConnectorConfig config) {
        config.setPathFormat(
            String.format(
                DAILY_PATH_FORMAT,
                config.getDirectoryDelimiter(),
                config.getDirectoryDelimiter()));
        return config;
    }
}
