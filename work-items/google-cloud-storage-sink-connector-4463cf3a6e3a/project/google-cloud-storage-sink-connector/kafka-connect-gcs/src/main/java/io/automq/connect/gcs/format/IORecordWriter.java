package io.automq.connect.gcs.format;

import java.io.IOException;
import org.apache.kafka.connect.sink.SinkRecord;

public interface IORecordWriter {
    public void write(SinkRecord var1) throws IOException;

    public void close() throws IOException;

    public void commit() throws IOException;
}

