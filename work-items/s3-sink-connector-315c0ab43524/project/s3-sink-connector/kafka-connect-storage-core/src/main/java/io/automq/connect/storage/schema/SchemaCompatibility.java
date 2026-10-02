package io.automq.connect.storage.schema;

import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.source.SourceRecord;

public interface SchemaCompatibility {

    SchemaCompatibilityResult shouldChangeSchema(
            ConnectRecord<?> record, Schema currentkeySchema, Schema currentValueSchema);

    SinkRecord project(SinkRecord record, Schema currentKeySchema, Schema currentValueSchema);

    SourceRecord project(SourceRecord record, Schema currentKeySchema, Schema currentValueSchema);
}
