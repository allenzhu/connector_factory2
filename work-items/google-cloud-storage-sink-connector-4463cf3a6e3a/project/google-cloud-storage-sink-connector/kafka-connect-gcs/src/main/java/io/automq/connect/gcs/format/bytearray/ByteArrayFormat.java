package io.automq.connect.gcs.format.bytearray;

import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;
import java.util.HashMap;
import org.apache.kafka.connect.converters.ByteArrayConverter;

public class ByteArrayFormat implements Format<GcsSinkConnectorConfig, String> {
    private final GcsStorage storage;
    private final ByteArrayConverter converter;

    public ByteArrayFormat(GcsStorage storage) {
        this.storage = storage;
        this.converter = new ByteArrayConverter();
        HashMap converterConfig = new HashMap();
        this.converter.configure(converterConfig, false);
    }

    public RecordWriterProvider<GcsSinkConnectorConfig> getRecordWriterProvider() {
        return new ByteArrayRecordWriterProvider(this.storage, this.converter);
    }

    public SchemaFileReader<GcsSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException("Reading schemas from GCS is not currently supported");
    }

    @Deprecated
    public Object getHiveFactory() {
        throw new UnsupportedOperationException("Hive integration is not currently supported in GCS Connector");
    }
}
