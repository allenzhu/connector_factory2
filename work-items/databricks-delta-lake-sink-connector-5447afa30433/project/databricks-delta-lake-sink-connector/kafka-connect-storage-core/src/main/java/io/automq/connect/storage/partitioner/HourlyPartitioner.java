package io.automq.connect.storage.partitioner;

import java.util.Map;
import java.util.concurrent.TimeUnit;

public class HourlyPartitioner<T> extends TimeBasedPartitioner<T> {
    @Override
    public void configure(Map<String, Object> config) {
        long partitionDurationMs = TimeUnit.HOURS.toMillis(1L);
        String delim = (String) config.get("directory.delim");
        String pathFormat =
                "'year'=YYYY" + delim + "'month'=MM" + delim + "'day'=dd" + delim + "'hour'=HH";
        config.put("partition.duration.ms", partitionDurationMs);
        config.put("path.format", pathFormat);
        super.configure(config);
    }
}
