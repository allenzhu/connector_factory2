package io.automq.connect.storage.partitioner;

import io.automq.connect.storage.common.StorageCommonConfig;

import java.util.Map;
import java.util.concurrent.TimeUnit;

public class HourlyPartitioner<T> extends TimeBasedPartitioner<T> {
    @Override
    public void configure(Map<String, Object> config) {
        long partitionDurationMs = TimeUnit.HOURS.toMillis(1);

        String delim = (String) config.get(StorageCommonConfig.DIRECTORY_DELIM_CONFIG);
        String pathFormat =
                "'year'=YYYY" + delim + "'month'=MM" + delim + "'day'=dd" + delim + "'hour'=HH";

        config.put(PartitionerConfig.PARTITION_DURATION_MS_CONFIG, partitionDurationMs);
        config.put(PartitionerConfig.PATH_FORMAT_CONFIG, pathFormat);

        super.configure(config);
    }
}
