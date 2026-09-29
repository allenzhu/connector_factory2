package io.automq.connect.azure.storage.format.bytearray;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.connect.storage.Converter;

public class ByteArrayFormat implements Format<AzureStorageSinkConnectorConfig, String> {
    final AzureStorage storage;
    private final Converter converter;

    public ByteArrayFormat(AzureStorage storage) {
        this.storage = storage;
        this.converter = new AzureByteArrayConverter();
        Map<String, Object> converterConfig = new HashMap<>();
        this.converter.configure(converterConfig, false);
    }

    @Override
    public RecordWriterProvider<AzureStorageSinkConnectorConfig> getRecordWriterProvider() {
        return new ByteArrayRecordWriterProvider(this.storage, this.converter);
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
}
