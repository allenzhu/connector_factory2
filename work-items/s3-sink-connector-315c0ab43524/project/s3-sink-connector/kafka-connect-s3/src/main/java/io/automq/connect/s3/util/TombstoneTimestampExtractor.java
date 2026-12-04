package io.automq.connect.s3.util;

import io.automq.connect.storage.partitioner.TimeBasedPartitioner.RecordTimestampExtractor;
import io.automq.connect.storage.partitioner.TimestampExtractor;

import org.apache.kafka.connect.connector.ConnectRecord;

import java.util.Map;

public class TombstoneTimestampExtractor implements TimestampExtractor {

    private final TimestampExtractor delegateTimestampExtractor;
    private static final TimestampExtractor recordTimestampExtractor =
            new RecordTimestampExtractor();

    public TombstoneTimestampExtractor(TimestampExtractor delegateTimestampExtractor) {
        this.delegateTimestampExtractor = delegateTimestampExtractor;
    }

    @Override
    public void configure(Map<String, Object> map) {
        delegateTimestampExtractor.configure(map);
        recordTimestampExtractor.configure(map);
    }

    @Override
    public Long extract(ConnectRecord<?> connectRecord) {
        if (connectRecord.value() == null) {
            return recordTimestampExtractor.extract(connectRecord);
        }
        return delegateTimestampExtractor.extract(connectRecord);
    }
}
