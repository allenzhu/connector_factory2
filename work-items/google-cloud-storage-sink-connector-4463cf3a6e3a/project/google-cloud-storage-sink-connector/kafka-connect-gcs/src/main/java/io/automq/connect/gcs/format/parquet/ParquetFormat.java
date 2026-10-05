package io.automq.connect.gcs.format.parquet;

import io.confluent.connect.avro.AvroData;
import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;

public class ParquetFormat implements Format<GcsSinkConnectorConfig, String> {
    private final GcsStorage storage;
    private final AvroData avroData;

    public ParquetFormat(GcsStorage storage) {
        this.storage = storage;
        this.avroData = new AvroData(storage.conf().avroDataConfig());
    }

    public RecordWriterProvider<GcsSinkConnectorConfig> getRecordWriterProvider() {
        return new ParquetRecordWriterProvider(this.storage, this.avroData);
    }

    public SchemaFileReader<GcsSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException("Reading schemas from GCS is not currently supported");
    }

    @Deprecated
    public Object getHiveFactory() {
        throw new UnsupportedOperationException("Hive integration is not currently supported in GCS Connector");
    }

    public AvroData getAvroData() {
        return this.avroData;
    }
}
