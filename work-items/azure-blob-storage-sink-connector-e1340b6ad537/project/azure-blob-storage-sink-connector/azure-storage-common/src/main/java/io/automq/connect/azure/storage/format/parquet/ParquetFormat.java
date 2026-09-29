package io.automq.connect.azure.storage.format.parquet;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.avro.AvroData;
import io.confluent.connect.storage.StorageSinkConnectorConfig;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;

public class ParquetFormat implements Format<AzureStorageSinkConnectorConfig, String> {
    private final AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage;
    private final AvroData avroData;

    public ParquetFormat(AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage) {
        this.storage = storage;
        this.avroData =
            new AvroData(((StorageSinkConnectorConfig) storage.conf()).avroDataConfig());
    }

    @Override
    public RecordWriterProvider<AzureStorageSinkConnectorConfig> getRecordWriterProvider() {
        return new ParquetRecordWriterProvider(this.storage, this.avroData);
    }

    @Override
    public SchemaFileReader<AzureStorageSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException(
            "Reading schemas from GCS is not currently supported");
    }

    @Override
    @Deprecated
    public Object getHiveFactory() {
        throw new UnsupportedOperationException(
            "Hive integration is not currently supported in GCS Connector");
    }

    public AvroData getAvroData() {
        return this.avroData;
    }
}
