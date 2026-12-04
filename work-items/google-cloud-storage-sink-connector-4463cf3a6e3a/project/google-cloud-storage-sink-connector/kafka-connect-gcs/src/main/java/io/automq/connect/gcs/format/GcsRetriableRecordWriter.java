package io.automq.connect.gcs.format;

import io.automq.connect.gcs.util.GcsErrorUtils;
import io.confluent.connect.storage.format.RecordWriter;
import java.io.IOException;
import org.apache.kafka.connect.sink.SinkRecord;

public class GcsRetriableRecordWriter implements RecordWriter {
    private final IORecordWriter writer;

    public GcsRetriableRecordWriter(IORecordWriter writer) {
        if (writer == null) {
            throw new NullPointerException("Gcs Retriable record writer was passed a null writer (IORecordWriter)");
        }
        this.writer = writer;
    }

    public void write(SinkRecord sinkRecord) {
        try {
            this.writer.write(sinkRecord);
        }
        catch (IOException e) {
            GcsErrorUtils.throwConnectException(e);
        }
    }

    public void commit() {
        try {
            this.writer.commit();
        }
        catch (IOException e) {
            GcsErrorUtils.throwConnectException(e);
        }
    }

    public void close() {
        try {
            this.writer.close();
        }
        catch (IOException e) {
            GcsErrorUtils.throwConnectException(e);
        }
    }
}
