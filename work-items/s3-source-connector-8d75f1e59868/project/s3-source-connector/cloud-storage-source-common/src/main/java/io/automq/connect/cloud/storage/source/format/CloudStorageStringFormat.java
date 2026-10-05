package io.automq.connect.cloud.storage.source.format;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.ValueOffset;

import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;

public class CloudStorageStringFormat extends StorageObjectFormat {
    private static final Logger log = LoggerFactory.getLogger(CloudStorageStringFormat.class);
    private static final String EXTENSION = "txt";
    private int readBufferSize = 131072;
    private StringReader stringReader;

    public CloudStorageStringFormat(StorageSourceConnectorConfig config) {
        super(config);
        this.readBufferSize = config.getSchemaCacheSize();
    }

    @Override
    public ValueOffset extractRecord(InputStream inputStream, long objectSize, long offset) {
        try {
            if (offset == 0L) {
                this.stringReader = new StringReader(inputStream, this.readBufferSize);
                if (!this.stringReader.hasNext()) {
                    return new ValueOffset(new SchemaAndValue(null, null), 0L, true);
                }
            }
            if (!this.stringReader.hasNext()) {
                throw new ConnectException(
                    String.format(
                        "Cannot get record with offset %d, no more records available",
                        offset));
            }
            log.trace("Attempting to extract next string record after offset {}", (Object) offset);
            StringReader.StringRecord stringRecord = this.stringReader.next();
            String record = stringRecord.getLine();
            return new ValueOffset(
                new SchemaAndValue(null, (Object) record),
                offset + 1L,
                !this.stringReader.hasNext());
        } catch (IOException e) {
            throw new MalformedDataException(
                "Failed to extract record from inputStream. Cause: " + e.getClass().getName());
        }
    }

    @Override
    public void skip(InputStream content, long offset) {
        try {
            this.stringReader = new StringReader(content, this.readBufferSize);
            int i = 0;
            while ((long) i < offset) {
                if (!this.stringReader.hasNext()) {
                    throw new ConnectException(
                        String.format(
                            "Cannot skip to record with offset %d, only %d records"
                                + " available",
                            offset, this.stringReader.getCurrentOffset()));
                }
                log.trace("Skipping record at offset {}", (Object) i);
                this.stringReader.next();
                ++i;
            }
        } catch (IOException e) {
            throw new MalformedDataException(
                "Failed to skip records in inputStream. Cause: " + e.getClass().getName());
        }
    }

    @Override
    public String getExtension() {
        return EXTENSION;
    }
}
