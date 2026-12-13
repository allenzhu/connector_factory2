package io.automq.connect.storage.partitioner;

import java.util.Map;
import java.util.concurrent.TimeUnit;

public class DailyPartitioner<T> extends TimeBasedPartitioner<T> {
    @Override
    public void configure(Map<String, Object> config) {
        long partitionDurationMs = TimeUnit.DAYS.toMillis(1L);
        String delim = (String) config.get("directory.delim");
        String pathFormat = "'year'=YYYY" + delim + "'month'=MM" + delim + "'day'=dd";
        config.put("partition.duration.ms", partitionDurationMs);
        config.put("path.format", pathFormat);
        super.configure(config);
    }
}
