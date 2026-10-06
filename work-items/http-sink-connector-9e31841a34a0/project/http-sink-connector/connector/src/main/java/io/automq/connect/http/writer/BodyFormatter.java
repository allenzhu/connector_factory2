package io.automq.connect.http.writer;

import org.apache.kafka.connect.sink.SinkRecord;

import java.io.IOException;
import java.util.List;

public interface BodyFormatter {
    public String formatBody(List<SinkRecord> var1) throws IOException;
}
