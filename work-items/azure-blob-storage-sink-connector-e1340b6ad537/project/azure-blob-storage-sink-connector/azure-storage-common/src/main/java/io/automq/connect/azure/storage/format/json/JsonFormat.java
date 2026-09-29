package io.automq.connect.azure.storage.format.json;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;
import io.automq.connect.utils.collect.ImmutableMap;
import java.util.Map;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.Converter;

public class JsonFormat implements Format<AzureStorageSinkConnectorConfig, String> {
    final AzureStorage storage;
    private final Converter converter;

    public JsonFormat(AzureStorage storage) {
        this.storage = storage;
        this.converter = new JsonConverter();
        Map<String, Object> converterConfig = ImmutableMap.of(
            "schemas.enable",
            "false",
            "schemas.cache.size",
            String.valueOf(storage.conf().get("schemas.cache.config")),
            "decimal.format",
            "NUMERIC"
        );
        this.converter.configure(converterConfig, false);
    }

    @Override
    public RecordWriterProvider<AzureStorageSinkConnectorConfig> getRecordWriterProvider() {
        return new JsonRecordWriterProvider(this.storage, this.converter);
    }

    @Override
    public SchemaFileReader<AzureStorageSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException("Reading schemas from this Azure is not currently supported");
    }

    @Deprecated
    @Override
    public Object getHiveFactory() {
        throw new UnsupportedOperationException("Hive integration is not currently supported in this Azure Connector");
    }
}
