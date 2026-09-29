package io.automq.connect.azure.storage.format.avro;

import io.confluent.connect.avro.AvroData;
import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;

public class AvroFormat implements Format<AzureStorageSinkConnectorConfig, String> {
    final AzureStorage storage;
    private final AvroData avroData;

    public AvroFormat(AzureStorage storage) {
        this.storage = storage;
        this.avroData = new AvroData(storage.conf().avroDataConfig());
    }

    @Override
    public RecordWriterProvider<AzureStorageSinkConnectorConfig> getRecordWriterProvider() {
        return new AvroRecordWriterProvider(this.storage, this.avroData);
    }

    @Override
    public SchemaFileReader<AzureStorageSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException(
            "Reading schemas from AzureStorageSinkConnector is not currently supported"
        );
    }

    @Deprecated
    @Override
    public Object getHiveFactory() {
        throw new UnsupportedOperationException(
            "Hive integration is not currently supported in AzureStorageSinkConnector"
        );
    }

    public AvroData getAvroData() {
        return this.avroData;
    }
}
