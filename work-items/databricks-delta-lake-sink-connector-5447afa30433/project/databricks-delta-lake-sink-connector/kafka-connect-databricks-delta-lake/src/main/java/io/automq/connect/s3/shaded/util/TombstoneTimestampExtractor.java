package io.automq.connect.s3.shaded.util;

import io.automq.connect.storage.partitioner.TimeBasedPartitioner;
import io.automq.connect.storage.partitioner.TimestampExtractor;
import java.util.Map;
import org.apache.kafka.connect.connector.ConnectRecord;

public class TombstoneTimestampExtractor implements TimestampExtractor {
    private final TimestampExtractor delegateTimestampExtractor;
    private static final TimestampExtractor recordTimestampExtractor =
            new TimeBasedPartitioner.RecordTimestampExtractor();

    public TombstoneTimestampExtractor(TimestampExtractor delegateTimestampExtractor) {
        this.delegateTimestampExtractor = delegateTimestampExtractor;
    }

    @Override
    public void configure(Map<String, Object> map) {
        this.delegateTimestampExtractor.configure(map);
        recordTimestampExtractor.configure(map);
    }

    @Override
    public Long extract(ConnectRecord<?> connectRecord) {
        if (connectRecord.value() == null) {
            return recordTimestampExtractor.extract(connectRecord);
        }
        return this.delegateTimestampExtractor.extract(connectRecord);
    }
}
