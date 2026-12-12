package io.automq.connect.s3.shaded.format.bytearray;

import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import io.automq.connect.s3.shaded.storage.S3Storage;
import io.automq.connect.storage.format.Format;
import io.automq.connect.storage.format.RecordWriterProvider;
import io.automq.connect.storage.format.SchemaFileReader;
import java.util.HashMap;
import org.apache.kafka.connect.converters.ByteArrayConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ByteArrayFormat implements Format<S3SinkConnectorConfig, String> {
    private static final Logger log = LoggerFactory.getLogger(ByteArrayFormat.class);
    private final S3Storage storage;
    private final ByteArrayConverter converter;

    public ByteArrayFormat(S3Storage storage) {
        this.storage = storage;
        this.converter = new ByteArrayConverter();
        HashMap converterConfig = new HashMap();
        this.converter.configure(converterConfig, false);
    }

    @Override
    public RecordWriterProvider<S3SinkConnectorConfig> getRecordWriterProvider() {
        return new ByteArrayRecordWriterProvider(this.storage, this.converter);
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
}
