package io.automq.connect.azure.storage.format.json;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.automq.connect.utils.collect.ImmutableMap;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;

import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.Converter;

import java.util.Map;

public class JsonFormat implements Format<AzureStorageSinkConnectorConfig, String> {
    final AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage;
    private final Converter converter;

    public JsonFormat(AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage) {
        this.storage = storage;
        this.converter = new JsonConverter();
        Map<String, String> converterConfig =
            ImmutableMap.of(
                "schemas.enable",
                "false",
                "schemas.cache.size",
                String.valueOf(
                    ((AzureStorageSinkConnectorConfig) storage.conf())
                                                                      .get("schemas.cache.config")),
                "decimal.format",
                "NUMERIC");
        this.converter.configure(converterConfig, false);
    }

    @Override
    public RecordWriterProvider<AzureStorageSinkConnectorConfig> getRecordWriterProvider() {
        return new JsonRecordWriterProvider(this.storage, this.converter);
    }

    @Override
    public SchemaFileReader<AzureStorageSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException(
            "Reading schemas from this Azure is not currently supported");
    }

    @Override
    @Deprecated
    public Object getHiveFactory() {
        throw new UnsupportedOperationException(
            "Hive integration is not currently supported in this Azure Connector");
    }
}
