package io.automq.connect.s3.format.parquet;

import io.automq.connect.s3.S3SinkConnectorConfig;
import io.automq.connect.s3.storage.S3Storage;
import io.automq.connect.storage.format.Format;
import io.automq.connect.storage.format.RecordWriterProvider;
import io.automq.connect.storage.format.SchemaFileReader;
import io.confluent.connect.avro.AvroData;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ParquetFormat implements Format<S3SinkConnectorConfig, String> {
    private static final Logger log = LoggerFactory.getLogger(ParquetFormat.class);
    private final S3Storage storage;
    private final AvroData avroData;

    // DO NOT change this signature, it is required for instantiation via reflection
    public ParquetFormat(S3Storage storage) {
        this.storage = storage;
        this.avroData = new AvroData(storage.conf().avroDataConfig());
    }

    @Override
    public RecordWriterProvider<S3SinkConnectorConfig> getRecordWriterProvider() {
        return new ParquetRecordWriterProvider(storage, avroData);
    }

    @Override
    public SchemaFileReader<S3SinkConnectorConfig, String> getSchemaFileReader() {
        log.debug("Reading schemas from S3 is not currently supported");
        throw new UnsupportedOperationException(
                "Reading schemas from S3 is not currently supported");
    }

    @Override
    @Deprecated
    public Object getHiveFactory() {
        log.debug("Hive integration is not currently supported in S3 Connector");
        throw new UnsupportedOperationException(
                "Hive integration is not currently supported in S3 Connector");
    }

    public AvroData getAvroData() {
        return avroData;
    }
}
