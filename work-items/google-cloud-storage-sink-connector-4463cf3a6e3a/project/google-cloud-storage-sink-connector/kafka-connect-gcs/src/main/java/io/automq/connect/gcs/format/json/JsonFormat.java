package io.automq.connect.gcs.format.json;

import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.connect.storage.format.SchemaFileReader;
import java.util.HashMap;
import org.apache.kafka.connect.json.JsonConverter;

public class JsonFormat implements Format<GcsSinkConnectorConfig, String> {
    private final GcsStorage storage;
    private final JsonConverter converter;

    public JsonFormat(GcsStorage storage) {
        this.storage = storage;
        this.converter = new JsonConverter();
        HashMap<String, String> converterConfig = new HashMap<String, String>();
        converterConfig.put("schemas.enable", "false");
        converterConfig.put("schemas.cache.size", String.valueOf(storage.conf().get("schemas.cache.config")));
        this.converter.configure(converterConfig, false);
    }

    public RecordWriterProvider<GcsSinkConnectorConfig> getRecordWriterProvider() {
        return new JsonRecordWriterProvider(this.storage, this.converter);
    }

    public SchemaFileReader<GcsSinkConnectorConfig, String> getSchemaFileReader() {
        throw new UnsupportedOperationException("Reading schemas from GCS is not currently supported");
    }

    @Deprecated
    public Object getHiveFactory() {
        throw new UnsupportedOperationException("Hive integration is not currently supported in GCS Connector");
    }
}
