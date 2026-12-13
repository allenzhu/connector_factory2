package io.automq.connect.s3.shaded.util;

import io.automq.connect.s3.shaded.format.RecordView;
import org.apache.kafka.connect.sink.SinkRecord;

public class Utils {
    public static String getAdjustedFilename(
            RecordView recordView, String filename, String initialExtension) {
        if (filename.endsWith(initialExtension)) {
            int index = filename.lastIndexOf(initialExtension);
            return filename.substring(0, index) + recordView.getExtension() + initialExtension;
        }
        return filename + recordView.getExtension() + initialExtension;
    }

    public static String sinkRecordToLoggableString(SinkRecord sinkRecord) {
        return "SinkRecord{kafkaOffset="
                + sinkRecord.kafkaOffset()
                + ", topic='"
                + sinkRecord.topic()
                + "', kafkaPartition="
                + sinkRecord.kafkaPartition()
                + "} ";
    }
}
