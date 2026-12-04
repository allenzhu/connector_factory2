package io.automq.connect.cloud.storage.source.format;

import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.Segment;
import io.automq.connect.cloud.storage.source.util.ValueOffset;

import org.apache.kafka.connect.data.SchemaAndValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;

public class CloudStorageByteArrayFormat extends StorageObjectFormat {
    private static final Logger log = LoggerFactory.getLogger(CloudStorageByteArrayFormat.class);
    private final ByteArrayConverter converter = new ByteArrayConverter();
    private final String extension;
    private final String lineSeparator;

    public CloudStorageByteArrayFormat(StorageSourceConnectorConfig config) {
        super(config);
        this.extension = config.getByteArrayExtension();
        this.lineSeparator = config.getByteArrayLineSeparator();
    }

    @Override
    public String getExtension() {
        return this.extension;
    }

    @Override
    public ValueOffset extractRecord(InputStream content, long objectSize, long offset) {
        log.trace("Attempting to extract next byte array record after offset {}", (Object) offset);
        Segment segment = this.readUntilSeparator(content, this.lineSeparator, objectSize, offset);
        byte[] bytes = segment.getValue();
        SchemaAndValue schemaAndValue = this.converter.toConnectData("", bytes);
        return new ValueOffset(
            schemaAndValue, offset + (long) segment.getLength(), segment.isLast());
    }
}
