package io.automq.connect.s3.shaded.storage;

import java.io.IOException;
import org.apache.kafka.connect.sink.SinkRecord;

public interface IORecordWriter {
    public void write(SinkRecord record) throws IOException;

    public void close() throws IOException;

    public void commit() throws IOException;
}
