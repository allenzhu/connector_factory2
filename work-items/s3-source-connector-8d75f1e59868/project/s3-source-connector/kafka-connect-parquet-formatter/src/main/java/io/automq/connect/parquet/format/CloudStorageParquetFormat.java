package io.automq.connect.parquet.format;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.inputstream.CloudObjectInputStream;
import io.automq.connect.cloud.storage.source.StorageObject;
import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.ValueOffset;
import io.automq.connect.parquet.format.reader.ParquetReader;
import io.automq.connect.parquet.format.reader.ParquetSchemaRecord;
import io.confluent.connect.avro.AvroData;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;

public class CloudStorageParquetFormat extends StorageObjectFormat {
    private static final Logger log = LoggerFactory.getLogger(CloudStorageParquetFormat.class);
    private static final String DEFAULT_EXTENSION = "parquet";
    private final AvroData avroData;
    private ParquetReader parquetReader;

    public CloudStorageParquetFormat(StorageSourceConnectorConfig config) {
        super(config);
        this.avroData = new AvroData(config.getSchemaCacheSize());
    }

    public ValueOffset extractRecord(InputStream content, long objectSize, long offset) {
        try {
            if (offset == 0L) {
                this.parquetReader = new ParquetReader(content);
                if (!this.parquetReader.hasNext()) {
                    return new ValueOffset(new SchemaAndValue(null, null), 0L, true);
                }
            }
            if (offset >= this.parquetReader.size()) {
                throw new ConnectException(
                    String.format(
                        "Cannot get record with offset %d in records of size %d",
                        offset, this.parquetReader.size()));
            }
            return this.getRecord(this.parquetReader.next());
        } catch (IOException e) {
            throw new MalformedDataException(
                "Failed to extract record from inputStream. Cause: " + e.getClass().getName());
        }
    }

    public String getExtension() {
        return DEFAULT_EXTENSION;
    }

    public void skip(InputStream content, long offset) {
        try {
            this.parquetReader = new ParquetReader(content);
            int i = 0;
            while ((long) i < offset) {
                if (!this.parquetReader.hasNext()) {
                    throw new ConnectException(
                        String.format(
                            "Cannot skip to record with offset %d in records of size %d",
                            offset, this.parquetReader.size()));
                }
                log.trace("Skipping record at offset {}", (Object) i);
                this.parquetReader.next();
                ++i;
            }
        } catch (IOException e) {
            throw new MalformedDataException(
                "Failed to skip records in inputStream. Cause: " + e.getClass().getName());
        }
    }

    private ValueOffset getRecord(ParquetReader.ParquetRecord parquetRecord) {
        if (parquetRecord.getOffset() > Integer.MAX_VALUE) {
            throw new MalformedDataException(
                "Long Value of offset exceeds maximum value of integer. Unable to cast offset"
                    + " value to integer.");
        }
        ParquetSchemaRecord parquetSchemaRecord = parquetRecord.getRecord();
        Schema schemaAvro = parquetSchemaRecord.getAvroSchema();
        GenericData.Record values = parquetSchemaRecord.getRecord();
        SchemaAndValue schemaAndValue = this.avroData.toConnectData(schemaAvro, (Object) values);
        boolean eof = false;
        if (!this.parquetReader.hasNext()) {
            eof = true;
        }
        return new ValueOffset(schemaAndValue, parquetRecord.getOffset() + 1L, eof);
    }

    public InputStream getObjectContent(StorageObject storageObject) {
        try {
            if (storageObject.getContentLength() > Integer.MAX_VALUE) {
                throw new MalformedDataException(
                    "Connector cannot process parquet files larger than 2GB");
            }
            return new CloudObjectInputStream.Builder(storageObject.getObjectContent()).build();
        } catch (IOException e) {
            throw new ConnectException("Failed to read content from storage object", (Throwable) e);
        }
    }
}
