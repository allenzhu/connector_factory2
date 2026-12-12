package io.automq.connect.s3.shaded.format;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;

public interface RecordView {
    public Schema getViewSchema(SinkRecord record, boolean enveloped);

    public Object getView(SinkRecord record, boolean enveloped);

    public String getExtension();
}
