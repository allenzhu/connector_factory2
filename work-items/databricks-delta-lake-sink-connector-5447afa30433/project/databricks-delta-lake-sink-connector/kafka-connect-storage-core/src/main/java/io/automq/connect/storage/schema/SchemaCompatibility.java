package io.automq.connect.storage.schema;

import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.source.SourceRecord;

public interface SchemaCompatibility {
    public SchemaCompatibilityResult shouldChangeSchema(
            ConnectRecord<?> var1, Schema var2, Schema var3);

    public SinkRecord project(SinkRecord var1, Schema var2, Schema var3);

    public SourceRecord project(SourceRecord var1, Schema var2, Schema var3);
}
