package io.automq.connect.storage.format;

import org.apache.kafka.connect.sink.SinkRecord;

import java.io.Closeable;

public interface RecordWriter extends Closeable {
    public void write(SinkRecord var1);

    @Override
    public void close();

    public void commit();
}
