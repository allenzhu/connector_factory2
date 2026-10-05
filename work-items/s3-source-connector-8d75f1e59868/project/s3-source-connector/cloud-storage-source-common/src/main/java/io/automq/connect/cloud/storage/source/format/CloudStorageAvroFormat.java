package io.automq.connect.cloud.storage.source.format;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.ValueOffset;
import io.confluent.connect.avro.AvroData;
import io.confluent.connect.avro.AvroDataConfig;

import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;

public class CloudStorageAvroFormat extends StorageObjectFormat {
    private static final Logger log = LoggerFactory.getLogger(CloudStorageAvroFormat.class);
    private static final String DEFAULT_AVRO_EXTENSION = ".avro";
    private final AvroData avroData;
    private DataFileStream<GenericRecord> reader;

    public CloudStorageAvroFormat(StorageSourceConnectorConfig config) {
        this(new AvroData(new AvroDataConfig(config.originals())), null);
    }

    CloudStorageAvroFormat(AvroData avroData, DataFileStream<GenericRecord> reader) {
        this.avroData = avroData;
        this.reader = reader;
    }

    @Override
    public String getExtension() {
        return DEFAULT_AVRO_EXTENSION;
    }

    @Override
    public ValueOffset extractRecord(InputStream content, long objectSize, long offset) {
        try {
            if (offset == 0L) {
                this.reader = new DataFileStream(content, (DatumReader) new GenericDatumReader());
                if (!this.reader.hasNext()) {
                    log.trace("No records found in Avro file");
                    return new ValueOffset(new SchemaAndValue(null, null), 0L, true);
                }
            }
            log.trace("Attempting to extract next avro record after offset {}", (Object) offset);
            GenericRecord values = (GenericRecord) this.reader.next();
            SchemaAndValue schemaAndValue =
                this.avroData.toConnectData(values.getSchema(), (Object) values);
            return new ValueOffset(schemaAndValue, offset + 1L, !this.reader.hasNext());
        } catch (IOException e) {
            throw new MalformedDataException(
                "Could not process next avro record. Cause: " + e.getClass().getName());
        }
    }

    @Override
    public void skip(InputStream content, long offset) {
        log.debug("Skipping to avro record offset {}", (Object) offset);
        try {
            this.reader = new DataFileStream(content, (DatumReader) new GenericDatumReader());
            int i = 0;
            while ((long) i < offset) {
                this.reader.next();
                ++i;
            }
        } catch (IOException e) {
            throw new MalformedDataException(
                "Could not process avro file before skipping. Cause: "
                    + e.getClass().getName());
        }
    }
}
