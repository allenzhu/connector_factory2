package io.automq.connect.http.writer;

import org.apache.kafka.connect.sink.SinkRecord;

import java.util.Collection;

public interface HttpWriter {
    public void write(Collection<SinkRecord> var1);
}
